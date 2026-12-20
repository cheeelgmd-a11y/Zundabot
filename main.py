import asyncio
import json
import logging
import os
import random
import re
import sqlite3
import xml.etree.ElementTree as ET
from datetime import date
from typing import Any
from urllib.parse import quote

import aiohttp
from aiogram import Bot, Dispatcher
from aiogram.types import Message
from aiogram.utils.backoff import BackoffConfig

logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
DATABASE = os.getenv("DATABASE_PATH", "zundamon.db")
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()

# Яндекс Диск
YANDEX_DISK_TOKEN = os.getenv("YANDEX_DISK_TOKEN", "").strip()
YANDEX_DISK_PATH = os.getenv(
    "YANDEX_DISK_PATH",
    "app:/zundamon/catalog.json"
).strip()
YANDEX_DISK_API = "https://cloud-api.yandex.net/v1/disk/resources"

STORAGE_CHANNEL_RAW = os.getenv("STORAGE_CHANNEL_ID", "").strip()
STORAGE_CHANNEL_ID: int | None = None

if STORAGE_CHANNEL_RAW:
    try:
        STORAGE_CHANNEL_ID = int(STORAGE_CHANNEL_RAW)
    except ValueError:
        logging.warning(
            "Некорректный STORAGE_CHANNEL_ID: %s",
            STORAGE_CHANNEL_RAW
        )

# Несколько администраторов: ADMIN_IDS=123456789,987654321
# Для совместимости поддерживается ADMIN_ID.
ADMIN_IDS = {
    int(value.strip())
    for value in os.getenv("ADMIN_IDS", "").split(",")
    if value.strip().isdigit()
}

legacy_admin_id = os.getenv("ADMIN_ID", "").strip()

if legacy_admin_id.isdigit() and int(legacy_admin_id) > 0:
    ADMIN_IDS.add(int(legacy_admin_id))


def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS


def zunda_text(text: str) -> str:
    cleaned = re.sub(r"(?<!\.)\.(?=\s|$|\n)", "", text)
    cleaned = re.sub(r"\n[ \t]*\n(?:[ \t]*\n)+", "\n\n", cleaned)
    return cleaned.strip()


RARITIES = {
    "обычный": 5,
    "обычная": 5,
    "необычный": 10,
    "необычная": 10,
    "редкий": 25,
    "редкая": 25,
    "эпический": 50,
    "эпическая": 50,
    "легендарный": 100,
    "легендарная": 100,
}

RARITY_CANONICAL = {
    "обычный": "Обычный",
    "обычная": "Обычный",
    "необычный": "Необычный",
    "необычная": "Необычный",
    "редкий": "Редкий",
    "редкая": "Редкий",
    "эпический": "Эпический",
    "эпическая": "Эпический",
    "легендарный": "Легендарный",
    "легендарная": "Легендарный",
}

USE_POSTGRES = bool(DATABASE_URL)

_pg_conn = None
_sqlite_conn: sqlite3.Connection | None = None
_bot_user_id: int | None = None

_yd_lock = asyncio.Lock()
_ai_chat_locks: dict[int, asyncio.Lock] = {}


def get_ai_chat_lock(chat_id: int) -> asyncio.Lock:
    lock = _ai_chat_locks.get(chat_id)

    if lock is None:
        lock = asyncio.Lock()
        _ai_chat_locks[chat_id] = lock

    return lock


def yd_enabled() -> bool:
    return bool(YANDEX_DISK_TOKEN and YANDEX_DISK_PATH)


def _yd_headers() -> dict[str, str]:
    return {
        "Authorization": f"OAuth {YANDEX_DISK_TOKEN}"
    }


def _normalize_pg_url(url: str) -> str:
    if url.startswith("postgres://"):
        return "postgresql://" + url[len("postgres://"):]

    return url


def _get_pg_conn():
    global _pg_conn

    import psycopg
    from psycopg.rows import dict_row

    if _pg_conn is None or _pg_conn.closed:
        _pg_conn = psycopg.connect(
            _normalize_pg_url(DATABASE_URL),
            row_factory=dict_row
        )

    return _pg_conn


def _get_sqlite_conn() -> sqlite3.Connection:
    global _sqlite_conn

    if _sqlite_conn is None:
        _sqlite_conn = sqlite3.connect(DATABASE)
        _sqlite_conn.row_factory = sqlite3.Row

    return _sqlite_conn


def _to_pg_sql(sql: str) -> str:
    return sql.replace("?", "%s")


def db_execute(sql: str, params: tuple[Any, ...] = ()):
    if USE_POSTGRES:
        pg = _get_pg_conn()

        try:
            with pg.cursor() as cur:
                cur.execute(_to_pg_sql(sql), params)
                return cur.rowcount

        except Exception:
            pg.rollback()
            raise

    conn = _get_sqlite_conn()
    cur = conn.execute(sql, params)

    return cur.rowcount


def db_fetchone(
    sql: str,
    params: tuple[Any, ...] = ()
) -> dict[str, Any] | None:

    if USE_POSTGRES:
        pg = _get_pg_conn()

        try:
            with pg.cursor() as cur:
                cur.execute(_to_pg_sql(sql), params)
                row = cur.fetchone()

                return dict(row) if row is not None else None

        except Exception:
            pg.rollback()
            raise

    conn = _get_sqlite_conn()
    row = conn.execute(sql, params).fetchone()

    return dict(row) if row is not None else None


def db_fetchall(
    sql: str,
    params: tuple[Any, ...] = ()
) -> list[dict[str, Any]]:

    if USE_POSTGRES:
        pg = _get_pg_conn()

        try:
            with pg.cursor() as cur:
                cur.execute(_to_pg_sql(sql), params)
                rows = cur.fetchall()

                return [dict(row) for row in rows]

        except Exception:
            pg.rollback()
            raise

    conn = _get_sqlite_conn()
    rows = conn.execute(sql, params).fetchall()

    return [dict(row) for row in rows]


def db_commit():
    if USE_POSTGRES:
        _get_pg_conn().commit()
    else:
        _get_sqlite_conn().commit()


def db_close():
    if _pg_conn is not None and not _pg_conn.closed:
        _pg_conn.close()

    if _sqlite_conn is not None:
        _sqlite_conn.close()


def init_db():
    if USE_POSTGRES:
        pg = _get_pg_conn()

        with pg.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id BIGINT PRIMARY KEY,
                    username TEXT DEFAULT '',
                    coins INTEGER DEFAULT 0,
                    reputation INTEGER DEFAULT 0,
                    last_daily TEXT DEFAULT ''
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS media (
                    id SERIAL PRIMARY KEY,
                    kind TEXT NOT NULL,
                    name TEXT NOT NULL,
                    file_id TEXT NOT NULL,
                    owner_id BIGINT NOT NULL,
                    rarity TEXT DEFAULT 'Обычный',
                    reward INTEGER DEFAULT 5,
                    archive_message_id BIGINT DEFAULT 0,
                    UNIQUE(kind, name)
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS media_claims (
                    user_id BIGINT NOT NULL,
                    media_id INTEGER NOT NULL
                        REFERENCES media(id) ON DELETE CASCADE,
                    PRIMARY KEY(user_id, media_id)
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS bot_settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS marriages (
                    user1 BIGINT NOT NULL,
                    user2 BIGINT NOT NULL,
                    PRIMARY KEY(user1, user2)
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS ai_chat_history (
                    id BIGSERIAL PRIMARY KEY,
                    chat_id BIGINT NOT NULL,
                    role TEXT NOT NULL,
                    content TEXT NOT NULL
                )
            """)

            cur.execute("""
                CREATE INDEX IF NOT EXISTS
                idx_ai_chat_history_chat_id_id
                ON ai_chat_history(chat_id, id DESC)
            """)

            cur.execute("""
                ALTER TABLE media
                ADD COLUMN IF NOT EXISTS archive_message_id
                BIGINT DEFAULT 0
            """)

        pg.commit()

        logging.info("База данных: PostgreSQL (DATABASE_URL)")
        return

    conn = _get_sqlite_conn()

    conn.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            username TEXT DEFAULT '',
            coins INTEGER DEFAULT 0,
            reputation INTEGER DEFAULT 0,
            last_daily TEXT DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS media (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            kind TEXT NOT NULL,
            name TEXT NOT NULL,
            file_id TEXT NOT NULL,
            owner_id INTEGER NOT NULL,
            rarity TEXT DEFAULT 'Обычный',
            reward INTEGER DEFAULT 5,
            archive_message_id INTEGER DEFAULT 0,
            UNIQUE(kind, name)
        );

        CREATE TABLE IF NOT EXISTS media_claims (
            user_id INTEGER NOT NULL,
            media_id INTEGER NOT NULL,
            PRIMARY KEY(user_id, media_id)
        );

        CREATE TABLE IF NOT EXISTS bot_settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS marriages (
            user1 INTEGER NOT NULL,
            user2 INTEGER NOT NULL,
            PRIMARY KEY(user1, user2)
        );

        CREATE TABLE IF NOT EXISTS ai_chat_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id INTEGER NOT NULL,
            role TEXT NOT NULL,
            content TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS
        idx_ai_chat_history_chat_id_id
        ON ai_chat_history(chat_id, id DESC);
    """)

    columns = {
        row["name"]
        for row in conn.execute(
            "PRAGMA table_info(media)"
        ).fetchall()
    }

    if "rarity" not in columns:
        conn.execute(
            "ALTER TABLE media ADD COLUMN rarity TEXT DEFAULT 'Обычный'"
        )

    if "reward" not in columns:
        conn.execute(
            "ALTER TABLE media ADD COLUMN reward INTEGER DEFAULT 5"
        )

    if "archive_message_id" not in columns:
        conn.execute(
            "ALTER TABLE media ADD COLUMN archive_message_id INTEGER DEFAULT 0"
        )

    conn.commit()

    logging.info(
        "База данных: локальный SQLite (%s)",
        DATABASE
    )


def ensure_user(user_id: int, username: str = ""):
    if USE_POSTGRES:
        db_execute(
            """
            INSERT INTO users(user_id, username)
            VALUES(?, ?)
            ON CONFLICT(user_id) DO NOTHING
            """,
            (user_id, username or "")
        )
    else:
        db_execute(
            """
            INSERT OR IGNORE INTO users(user_id, username)
            VALUES(?, ?)
            """,
            (user_id, username or "")
        )

    if username:
        db_execute(
            "UPDATE users SET username=? WHERE user_id=?",
            (username, user_id)
        )

    db_commit()


def get_setting(key: str) -> str | None:
    row = db_fetchone(
        "SELECT value FROM bot_settings WHERE key=?",
        (key,)
    )

    return row["value"] if row else None


def set_setting(key: str, value: str):
    if USE_POSTGRES:
        db_execute(
            """
            INSERT INTO bot_settings(key, value)
            VALUES(?, ?)
            ON CONFLICT(key)
            DO UPDATE SET value=EXCLUDED.value
            """,
            (key, value)
        )
    else:
        db_execute(
            """
            INSERT INTO bot_settings(key, value)
            VALUES(?, ?)
            ON CONFLICT(key)
            DO UPDATE SET value=excluded.value
            """,
            (key, value)
        )

    db_commit()


def build_disk_payload() -> dict[str, Any]:
    media_rows = db_fetchall(
        """
        SELECT id, kind, name, file_id, owner_id,
               rarity, reward, archive_message_id
        FROM media
        ORDER BY id
        """
    )

    claim_rows = db_fetchall(
        """
        SELECT mc.user_id, m.kind, m.name
        FROM media_claims mc
        JOIN media m ON m.id = mc.media_id
        """
    )

    claims_map: dict[tuple[str, str], list[int]] = {}

    for row in claim_rows:
        key = (row["kind"], row["name"].lower())

        claims_map.setdefault(key, []).append(
            int(row["user_id"])
        )

    media_items = []

    for row in media_rows:
        key = (row["kind"], row["name"].lower())

        media_items.append({
            "kind": row["kind"],
            "name": row["name"],
            "file_id": row["file_id"],
            "owner_id": int(row["owner_id"]),
            "rarity": row["rarity"] or "Обычный",
            "reward": int(
                row["reward"]
                if row["reward"] is not None
                else 5
            ),
            "archive_message_id": int(
                row["archive_message_id"] or 0
            ),
            "claimed_by": sorted(
                set(claims_map.get(key, []))
            ),
        })

    sticker_rows = db_fetchall(
        """
        SELECT key, value
        FROM bot_settings
        WHERE key LIKE ?
        ORDER BY key
        """,
        ("sticker:%",)
    )

    stickers = {
        row["key"].split(":", 1)[1]: row["value"]
        for row in sticker_rows
    }

    return {
        "version": 1,
        "media": media_items,
        "stickers": stickers,
    }


def apply_disk_payload(payload: dict[str, Any]):
    media_items = payload.get("media") or []
    stickers = payload.get("stickers") or {}

    for item in media_items:
        kind = str(item.get("kind", "")).strip()
        name = str(item.get("name", "")).strip()
        file_id = str(item.get("file_id", "")).strip()

        if not kind or not name or not file_id:
            continue

        owner_id = int(item.get("owner_id") or 0)
        rarity = str(item.get("rarity") or "Обычный")

        reward = int(
            item.get("reward")
            if item.get("reward") is not None
            else 5
        )

        archive_msg_id = int(
            item.get("archive_message_id") or 0
        )

        if USE_POSTGRES:
            db_execute(
                """
                INSERT INTO media(
                    kind, name, file_id, owner_id,
                    rarity, reward, archive_message_id
                )
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(kind, name) DO UPDATE SET
                    file_id=EXCLUDED.file_id,
                    owner_id=CASE
                        WHEN EXCLUDED.owner_id != 0
                        THEN EXCLUDED.owner_id
                        ELSE media.owner_id
                    END,
                    rarity=EXCLUDED.rarity,
                    reward=EXCLUDED.reward,
                    archive_message_id=CASE
                        WHEN EXCLUDED.archive_message_id != 0
                        THEN EXCLUDED.archive_message_id
                        ELSE media.archive_message_id
                    END
                """,
                (
                    kind,
                    name,
                    file_id,
                    owner_id,
                    rarity,
                    reward,
                    archive_msg_id
                )
            )
        else:
            db_execute(
                """
                INSERT INTO media(
                    kind, name, file_id, owner_id,
                    rarity, reward, archive_message_id
                )
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(kind, name) DO UPDATE SET
                    file_id=excluded.file_id,
                    owner_id=CASE
                        WHEN excluded.owner_id != 0
                        THEN excluded.owner_id
                        ELSE media.owner_id
                    END,
                    rarity=excluded.rarity,
                    reward=excluded.reward,
                    archive_message_id=CASE
                        WHEN excluded.archive_message_id != 0
                        THEN excluded.archive_message_id
                        ELSE media.archive_message_id
                    END
                """,
                (
                    kind,
                    name,
                    file_id,
                    owner_id,
                    rarity,
                    reward,
                    archive_msg_id
                )
            )

        media_row = db_fetchone(
            """
            SELECT id FROM media
            WHERE kind=? AND lower(name)=lower(?)
            """,
            (kind, name)
        )

        if media_row:
            for uid in item.get("claimed_by") or []:
                try:
                    uid_int = int(uid)
                except (TypeError, ValueError):
                    continue

                ensure_user(uid_int, "")

                if USE_POSTGRES:
                    db_execute(
                        """
                        INSERT INTO media_claims(user_id, media_id)
                        VALUES(?, ?)
                        ON CONFLICT DO NOTHING
                        """,
                        (uid_int, media_row["id"])
                    )
                else:
                    db_execute(
                        """
                        INSERT OR IGNORE INTO media_claims(
                            user_id, media_id
                        )
                        VALUES(?, ?)
                        """,
                        (uid_int, media_row["id"])
                    )

    for sticker_name, sticker_file_id in stickers.items():
        if sticker_name and sticker_file_id:
            set_setting(
                "sticker:" + str(sticker_name).lower(),
                str(sticker_file_id)
            )

    db_commit()


def _parent_disk_paths(file_path: str) -> list[str]:
    if file_path.startswith("app:/"):
        prefix = "app:/"
        rest = file_path[len(prefix):].strip("/")
    else:
        prefix = "/"
        rest = file_path.strip("/")

    if "/" not in rest:
        return []

    parts = rest.split("/")[:-1]

    paths: list[str] = []
    cur = ""

    for part in parts:
        cur = f"{cur}/{part}" if cur else part
        paths.append(prefix + cur)

    return paths


async def _ensure_disk_parent_dirs(
    session: aiohttp.ClientSession
):
    for folder in _parent_disk_paths(YANDEX_DISK_PATH):
        async with session.put(
            YANDEX_DISK_API,
            params={"path": folder},
            headers=_yd_headers()
        ) as resp:

            if resp.status not in (200, 201, 409):
                text = await resp.text()

                logging.warning(
                    "Яндекс Диск mkdir %s -> %s: %s",
                    folder,
                    resp.status,
                    text
                )


async def download_catalog_from_disk() -> dict[str, Any] | None:
    if not yd_enabled():
        return None

    timeout = aiohttp.ClientTimeout(total=20)

    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(
            f"{YANDEX_DISK_API}/download",
            params={"path": YANDEX_DISK_PATH},
            headers=_yd_headers()
        ) as resp:

            if resp.status == 404:
                return None

            if resp.status != 200:
                text = await resp.text()

                raise RuntimeError(
                    f"Яндекс Диск download {resp.status}: {text}"
                )

            data = await resp.json()
            href = data.get("href")

            if not href:
                return None

        async with session.get(href) as file_resp:
            if file_resp.status != 200:
                text = await file_resp.text()

                raise RuntimeError(
                    f"Яндекс Диск file fetch "
                    f"{file_resp.status}: {text}"
                )

            raw_text = await file_resp.text()
            parsed = json.loads(raw_text)

            return parsed if isinstance(parsed, dict) else None


async def upload_catalog_to_disk(payload: dict[str, Any]):
    if not yd_enabled():
        return

    raw_bytes = json.dumps(
        payload,
        ensure_ascii=False,
        indent=2
    ).encode("utf-8")

    timeout = aiohttp.ClientTimeout(total=25)

    async with aiohttp.ClientSession(timeout=timeout) as session:
        await _ensure_disk_parent_dirs(session)

        async with session.get(
            f"{YANDEX_DISK_API}/upload",
            params={
                "path": YANDEX_DISK_PATH,
                "overwrite": "true"
            },
            headers=_yd_headers()
        ) as resp:

            if resp.status != 200:
                text = await resp.text()

                raise RuntimeError(
                    f"Яндекс Диск upload link "
                    f"{resp.status}: {text}"
                )

            data = await resp.json()
            href = data.get("href")

            if not href:
                raise RuntimeError(
                    "Яндекс Диск не вернул ссылку загрузки"
                )

        async with session.put(
            href,
            data=raw_bytes
        ) as put_resp:

            if put_resp.status not in (200, 201, 202):
                text = await put_resp.text()

                raise RuntimeError(
                    f"Яндекс Диск PUT "
                    f"{put_resp.status}: {text}"
                )


async def save_catalog_to_disk() -> bool:
    if not yd_enabled():
        return False

    async with _yd_lock:
        try:
            payload = build_disk_payload()
            await upload_catalog_to_disk(payload)
            return True

        except Exception:
            logging.exception(
                "Не удалось сохранить каталог на Яндекс Диск (%s)",
                YANDEX_DISK_PATH
            )
            return False


async def restore_catalog_from_disk() -> bool:
    if not yd_enabled():
        logging.info(
            "Яндекс Диск не настроен "
            "(нужны YANDEX_DISK_TOKEN и YANDEX_DISK_PATH)"
        )
        return False

    async with _yd_lock:
        try:
            payload = await download_catalog_from_disk()

            if not payload:
                logging.info(
                    "На Яндекс Диске пока нет файла %s",
                    YANDEX_DISK_PATH
                )
                return False

            apply_disk_payload(payload)

            logging.info(
                "Каталог скачан с Яндекс Диска (%s): "
                "медиа=%s, стикеров=%s",
                YANDEX_DISK_PATH,
                len(payload.get("media") or []),
                len(payload.get("stickers") or {})
            )

            return True

        except Exception:
            logging.exception(
                "Не удалось скачать каталог с Яндекс Диска (%s)",
                YANDEX_DISK_PATH
            )
            return False


def schedule_disk_sync():
    if yd_enabled():
        asyncio.create_task(save_catalog_to_disk())


async def is_storage_channel_valid(bot: Bot) -> bool:
    if not STORAGE_CHANNEL_ID:
        return False

    # ID Telegram-каналов обычно отрицательные.
    if STORAGE_CHANNEL_ID > 0:
        logging.warning(
            "STORAGE_CHANNEL_ID=%s некорректен",
            STORAGE_CHANNEL_ID
        )
        return False

    return True


async def archive_message_to_channel(
    bot: Bot,
    source_message: Message,
    tag: str
) -> int:

    if not await is_storage_channel_valid(bot):
        return 0

    try:
        copied = await bot.copy_message(
            chat_id=STORAGE_CHANNEL_ID,
            from_chat_id=source_message.chat.id,
            message_id=source_message.message_id
        )

        await bot.send_message(
            chat_id=STORAGE_CHANNEL_ID,
            text=zunda_text(f"📦 Архив: {tag} 🫛"),
            reply_to_message_id=copied.message_id
        )

        return int(copied.message_id)

    except Exception:
        logging.exception(
            "Не удалось скопировать материал "
            "в STORAGE_CHANNEL_ID=%s",
            STORAGE_CHANNEL_ID
        )
        return 0


def parse_command(text: str):
    parts = (text or "").strip().split(maxsplit=2)

    if not parts or parts[0].lower() != "зунда":
        return None, ""

    if len(parts) == 1:
        return "help", ""

    action = parts[1].lower()
    argument = parts[2].strip() if len(parts) > 2 else ""

    return action, argument


def add_ai_chat_message(
    chat_id: int,
    role: str,
    content: str
):
    """Сохраняет сообщение общего контекста конкретного Telegram-чата."""

    content = (content or "").strip()[:4000]

    if not content:
        return

    db_execute(
        """
        INSERT INTO ai_chat_history(chat_id, role, content)
        VALUES(?, ?, ?)
        """,
        (chat_id, role, content)
    )

    db_execute(
        """
        DELETE FROM ai_chat_history
        WHERE chat_id=?
        AND id NOT IN (
            SELECT id
            FROM ai_chat_history
            WHERE chat_id=?
            ORDER BY id DESC
            LIMIT 100
        )
        """,
        (chat_id, chat_id)
    )

    db_commit()


def get_ai_chat_history(
    chat_id: int,
    limit: int = 24
) -> list[dict[str, str]]:

    rows = db_fetchall(
        """
        SELECT role, content
        FROM ai_chat_history
        WHERE chat_id=?
        ORDER BY id DESC
        LIMIT ?
        """,
        (chat_id, limit)
    )

    rows.reverse()

    return rows


async def get_gemini_answer(
    chat_id: int,
    prompt: str,
    speaker_name: str
) -> str:

    if not GEMINI_API_KEY:
        return zunda_text(
            "❗ ИИ пока не настроен, добавь GEMINI_API_KEY "
            "в Render, нанода 🫛"
        )

    lock = get_ai_chat_lock(chat_id)

    async with lock:
        try:
            from openai import AsyncOpenAI

            add_ai_chat_message(
                chat_id,
                "user",
                f"{speaker_name}: {prompt}"
            )

            history = get_ai_chat_history(chat_id)

            messages = [{
                "role": "system",
                "content": (
                    "Ты Зундамон — бодрый, дружелюбный дух-горошек "
                    "из эдамаме 🫛. "
                    "Ты общаешься в общем групповом чате и отвечаешь "
                    "на сообщения участников. "
                    "Учитывай историю разговора, помни, кто что сказал, "
                    "не приписывай одному участнику слова другого. "
                    "Отвечай естественно, дружелюбно и по теме. "
                    "Отвечай по-русски от лица Зундамона. "
                    "Естественно вставляй «нанода» и эмодзи "
                    "💚✅🎉😎⚡🔥🌟✨🫛 по смыслу. "
                    "Пиши коротко: обычно 1–3 предложения. "
                    "Не делай большие пустые промежутки между фразами. "
                    "Не повторяй одну мысль. "
                    "Подробно объясняй только если собеседник попросил. "
                    "Не ставь точки в конце предложений и строк."
                )
            }]

            messages.extend(history)

            async with AsyncOpenAI(
                api_key=GEMINI_API_KEY,
                base_url=(
                    "https://generativelanguage.googleapis.com/"
                    "v1beta/openai/"
                ),
                timeout=45.0,
                max_retries=2
            ) as client:

                response = await client.chat.completions.create(
                    model=GEMINI_MODEL,
                    messages=messages
                )

            raw = (
                response.choices[0].message.content
                if response.choices
                else None
            )

            if not raw or not str(raw).strip():
                logging.warning(
                    "Gemini returned an empty response (model=%s)",
                    GEMINI_MODEL
                )

                return zunda_text(
                    "❗ ИИ вернул пустой ответ, "
                    "попробуй переформулировать вопрос, нанода 🫛"
                )

            answer = zunda_text(str(raw))

            add_ai_chat_message(
                chat_id,
                "assistant",
                answer
            )

            return answer

        except ImportError:
            logging.exception(
                "OpenAI SDK is missing; install package 'openai'"
            )

            return zunda_text(
                "❗ Модуль ИИ не установлен на сервере, "
                "добавь openai в requirements.txt, нанода 🫛"
            )

        except Exception as exc:
            status = getattr(exc, "status_code", None)

            logging.exception(
                "Gemini request failed (model=%s, status=%s)",
                GEMINI_MODEL,
                status
            )

            if status in (401, 403):
                return zunda_text(
                    "❗ Ключ Gemini недействителен или не имеет "
                    "доступа к API, проверь GEMINI_API_KEY, нанода 🫛"
                )

            if status == 404:
                return zunda_text(
                    "❗ Модель Gemini не найдена, "
                    "проверь GEMINI_MODEL в настройках Render, нанода 🫛"
                )

            if status == 429:
                return zunda_text(
                    "❗ У Gemini временно закончился лимит запросов, "
                    "попробуй чуть позже, нанода 🫛"
                )

            return zunda_text(
                "❗ Не удалось связаться с ИИ, "
                "попробуй позже, нанода 🫛"
            )


# =========================
# НОВОСТИ
# =========================

async def get_news(topic: str = "") -> str:
    if not topic:
        topic = "главные новости"

    url = (
        "https://news.google.com/rss/search?q="
        + quote(topic)
        + "&hl=ru&gl=RU&ceid=RU:ru"
    )

    timeout = aiohttp.ClientTimeout(total=15)

    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(
                url,
                headers={
                    "User-Agent": "Mozilla/5.0 ZundamonBot/1.0"
                }
            ) as response:

                if response.status != 200:
                    return (
                        "❗ Не получилось получить новости, "
                        "попробуй немного позже, нанода 🫛"
                    )

                xml_data = await response.text()

        root = ET.fromstring(xml_data)
        items = root.findall(".//item")

        if not items:
            return (
                "❗ По этой теме пока не нашлось новостей, нанода 🫛"
            )

        lines = [
            f"📰 Свежие новости: {topic}",
            ""
        ]

        for item in items[:6]:
            title = item.findtext("title", default="Без заголовка")
            link = item.findtext("link", default="")
            pub_date = item.findtext("pubDate", default="")

            title = title.strip()

            lines.append(f"🌟 {title}")

            if pub_date:
                lines.append(f"🕒 {pub_date}")

            if link:
                lines.append(link.strip())

            lines.append("")

        lines.append("💚 Новости найдены, нанода 🫛")

        return zunda_text("\n".join(lines))

    except asyncio.TimeoutError:
        return (
            "❗ Сервис новостей долго отвечает, "
            "попробуй позже, нанода 🫛"
        )

    except Exception:
        logging.exception("Ошибка получения новостей")

        return (
            "❗ Не удалось загрузить новости, "
            "попробуй немного позже, нанода 🫛"
        )


async def send_media(
    bot: Bot,
    message: Message,
    kind: str,
    name: str = "",
    allow_reward: bool = False
):
    if name:
        item = db_fetchone(
            """
            SELECT * FROM media
            WHERE kind=? AND lower(name)=lower(?)
            """,
            (kind, name)
        )
    else:
        item = db_fetchone(
            """
            SELECT * FROM media
            WHERE kind=?
            ORDER BY RANDOM()
            LIMIT 1
            """,
            (kind,)
        )

    if not item:
        await message.reply(
            zunda_text(
                "❗ Пока таких материалов нет в библиотеке, нанода 🫛"
            )
        )
        return

    if kind == "art":
        reward_text = ""

        if allow_reward and message.from_user:
            claimed = db_fetchone(
                """
                SELECT 1 FROM media_claims
                WHERE user_id=? AND media_id=?
                """,
                (message.from_user.id, item["id"])
            )

            if not claimed:
                ensure_user(
                    message.from_user.id,
                    message.from_user.username or ""
                )

                if USE_POSTGRES:
                    db_execute(
                        """
                        INSERT INTO media_claims(user_id, media_id)
                        VALUES(?, ?)
                        ON CONFLICT DO NOTHING
                        """,
                        (message.from_user.id, item["id"])
                    )
                else:
                    db_execute(
                        """
                        INSERT OR IGNORE INTO media_claims(
                            user_id, media_id
                        )
                        VALUES(?, ?)
                        """,
                        (message.from_user.id, item["id"])
                    )

                db_execute(
                    """
                    UPDATE users
                    SET coins=coins+?
                    WHERE user_id=?
                    """,
                    (item["reward"], message.from_user.id)
                )

                db_commit()

                reward_text = (
                    f"\n✅ Награда: +{item['reward']} "
                    f"💲 зундамонет, нанода"
                )

                schedule_disk_sync()

        caption = zunda_text(
            f"💚 Арт «{item['name']}» 🫛\n"
            f"Редкость: {item['rarity']}"
            f"{reward_text}"
        )

        await message.reply_photo(
            item["file_id"],
            caption=caption
        )

    else:
        await message.reply_audio(
            item["file_id"],
            caption=zunda_text(
                f"💚 Песня «{item['name']}» 🫛"
            )
        )


async def handle_message(message: Message, bot: Bot):
    global _bot_user_id

    # Игнорируем сообщения без отправителя.
    if not message.from_user:
        return

    # Не отвечаем самой себе.
    if message.from_user.is_bot:
        return

    if _bot_user_id is not None and message.from_user.id == _bot_user_id:
        return

    raw_text = message.text or message.caption or ""
    text = raw_text.strip()

    # Не отвечаем на команды других ботов и Telegram-команды.
    if text.startswith("/"):
        return

    action, arg = parse_command(text)

    # =========================
    # АВТООТВЕТ НА СООБЩЕНИЯ
    # =========================

    if action is None:
        speaker = (
            message.from_user.full_name
            or message.from_user.username
            or "Участник"
        )

        # Определяем содержимое сообщения, даже если в нём нет текста.
        if text:
            prompt = text
        elif message.photo:
            prompt = "[Участник отправил фотографию]"
        elif message.video:
            prompt = "[Участник отправил видео]"
        elif message.animation:
            prompt = "[Участник отправил GIF-анимацию]"
        elif message.sticker:
            prompt = (
                "[Участник отправил стикер. "
                f"Эмодзи стикера: {message.sticker.emoji or 'нет'}]"
            )
        elif message.voice:
            prompt = "[Участник отправил голосовое сообщение]"
        elif message.audio:
            prompt = "[Участник отправил аудиофайл]"
        elif message.document:
            prompt = "[Участник отправил файл]"
        elif message.video_note:
            prompt = "[Участник отправил видеосообщение]"
        elif message.location:
            prompt = "[Участник отправил геолокацию]"
        elif message.contact:
            prompt = "[Участник отправил контакт]"
        elif message.poll:
            prompt = (
                "[Участник создал опрос: "
                f"{message.poll.question}]"
            )
        else:
            prompt = "[Участник отправил сообщение]"

        # Небольшая задержка перед ответом.
        await asyncio.sleep(random.uniform(0.8, 1.5))

        # Повторно проверяем отправителя перед ответом.
        if message.from_user.is_bot:
            return

        answer = await get_gemini_answer(
            message.chat.id,
            prompt,
            speaker
        )

        try:
            await message.reply(answer)
        except Exception:
            logging.exception(
                "Не удалось отправить автоответ в чат %s",
                message.chat.id
            )

        return

    user_id = message.from_user.id

    ensure_user(
        user_id,
        message.from_user.username or ""
    )

    if action in ("help", "помощь", "команды"):
        await message.reply(
            zunda_text(
                "🫛 Команды Зундамона, нанода 💚\n"
                "зунда профиль — профиль\n"
                "зунда баланс — баланс 💲\n"
                "зунда работа — заработать монеты 💲\n"
                "зунда дейли — ежедневная награда 💲\n"
                "зунда топ — рейтинг богачей 💲\n"
                "зунда арт — случайный арт с наградой 💚\n"
                "зунда арт [название] — арт без награды\n"
                "зунда песня [название] — песня\n"
                "зунда стикеры — список стикеров\n"
                "зунда [название стикера] — отправить стикер\n"
                "зунда ии [вопрос] — поболтать с Зундамоном 💚\n"
                "зунда новости — свежие новости 📰\n"
                "зунда новости [тема] — новости по теме 📰\n"
                "зунда монетка — орёл или решка\n"
                "зунда кубик — бросить игровой кубик 🎲\n"
                "зунда шар ВОПРОС — ответ магического шара 🔮\n"
                "зунда выбор вариант 1 | вариант 2 — выбрать случайно\n"
                "зунда обнять / погладить — действие над сообщением участника\n"
                "зунда забыть — очистить память ИИ этого чата (админ)\n"
                "зунда реп [ответ на сообщение] — репутация 💚\n"
                "зунда синк — скачать каталог с Яндекс Диска (админ) ✅\n"
                "зунда добавить арт [редкость] НАЗВАНИЕ — фото с подписью или ответ (админ)\n"
                "зунда добавить песню НАЗВАНИЕ — аудио с подписью или ответ (админ)\n"
                "зунда редкость НАЗВАНИЕ РЕДКОСТЬ — редкость арта (админ)\n"
                "зунда удалить арт НАЗВАНИЕ — удалить арт (админ)\n"
                "зунда удалить песню НАЗВАНИЕ — удалить песню (админ)\n"
                "зунда установить НАЗВАНИЕ — сохранить стикер (админ)\n"
                "зунда удалить стикер НАЗВАНИЕ — удалить стикер (админ)"
            )
        )
        return

    if action in ("синк", "sync"):
        if not is_admin(user_id):
            await message.reply(
                zunda_text(
                    "❗ Эта команда только для админов, нанода 🫛"
                )
            )
            return

        if not yd_enabled():
            await message.reply(
                zunda_text(
                    "❗ Яндекс Диск не настроен "
                    "в переменных окружения, нанода 🫛"
                )
            )
            return

        ok = await restore_catalog_from_disk()

        await message.reply(
            zunda_text(
                "✅ Каталог скачан и восстановлен "
                "с Яндекс Диска, нанода 🫛"
            )
            if ok
            else zunda_text(
                "❗ Не удалось скачать каталог с Диска, "
                "проверь файл и токен, нанода 🫛"
            )
        )
        return

    if action in ("профиль", "проф"):
        row = db_fetchone(
            "SELECT * FROM users WHERE user_id=?",
            (user_id,)
        )

        await message.reply(
            zunda_text(
                f"💚 Профиль {message.from_user.full_name} 🫛\n"
                f"💲 Зундамонеты: {row['coins']}\n"
                f"💚 Репутация: {row['reputation']}, нанода"
            )
        )
        return

    if action in ("баланс", "монеты"):
        row = db_fetchone(
            "SELECT coins FROM users WHERE user_id=?",
            (user_id,)
        )

        await message.reply(
            zunda_text(
                f"💲 У тебя {row['coins']} зундамонет, нанода 🫛"
            )
        )
        return

    if action in ("работа", "ворк"):
        amount = random.randint(10, 40)

        db_execute(
            "UPDATE users SET coins=coins+? WHERE user_id=?",
            (amount, user_id)
        )

        db_commit()

        await message.reply(
            zunda_text(
                f"✅ Ты поработал и получил +{amount} 💲, нанода 🫛"
            )
        )
        return

    if action in ("дейли", "daily"):
        today = date.today().isoformat()

        row = db_fetchone(
            "SELECT last_daily FROM users WHERE user_id=?",
            (user_id,)
        )

        if row and row["last_daily"] == today:
            await message.reply(
                zunda_text(
                    "❗ Сегодня награда уже взята, "
                    "приходи завтра, нанода 🫛"
                )
            )
            return

        amount = 50

        db_execute(
            """
            UPDATE users
            SET coins=coins+?, last_daily=?
            WHERE user_id=?
            """,
            (amount, today, user_id)
        )

        db_commit()

        await message.reply(
            zunda_text(
                f"✅ Ежедневная награда: +{amount} 💲, нанода 🫛"
            )
        )
        return

    if action in ("топ", "топмонет"):
        rows = db_fetchall(
            """
            SELECT username, user_id, coins
            FROM users
            ORDER BY coins DESC
            LIMIT 10
            """
        )

        lines = ["💲 Топ богачей 🫛"]

        for i, row in enumerate(rows, 1):
            name = (
                "@" + row["username"]
                if row["username"]
                else f"ID {row['user_id']}"
            )

            lines.append(
                f"{i} {name} — {row['coins']} 💲"
            )

        await message.reply(
            zunda_text("\n".join(lines))
        )
        return

    if action in ("кубик", "кости", "dice"):
        await message.reply_dice(emoji="🎲")
        return

    if action in ("шар", "8ball"):
        if not arg:
            await message.reply(
                zunda_text(
                    "❗ Задай вопрос магическому шару, нанода 🫛"
                )
            )
            return

        answer = random.choice([
            "💚 Определённо да, нанода 🫛",
            "✅ Похоже, что да, нанода 🫛",
            "🔮 Звёзды говорят: возможно, нанода",
            "🤔 Пока не могу сказать, нанода 🫛",
            "❗ Скорее нет, нанода 🫛",
            "💚 Лучше спросить позже, нанода 🫛",
        ])

        await message.reply(
            zunda_text(f"🔮 {answer}")
        )
        return

    if action == "выбор":
        options = [
            part.strip()
            for part in arg.split("|")
            if part.strip()
        ]

        if len(options) < 2:
            await message.reply(
                zunda_text(
                    "❗ Напиши варианты через вертикальную черту: "
                    "зунда выбор чай | кофе 🫛"
                )
            )
            return

        chosen = random.choice(options)

        await message.reply(
            zunda_text(
                f"💚 Зундамон выбирает: {chosen}, нанода 🫛"
            )
        )
        return

    if action in ("обнять", "погладить"):
        target = message.reply_to_message

        if target and target.from_user:
            target_name = (
                target.from_user.full_name
                or target.from_user.username
                or "тебя"
            )
        else:
            target_name = "всех в чате"

        if action == "обнять":
            response = (
                f"🫂 Зундамон крепко обнимает "
                f"{target_name}, нанода 💚"
            )
        else:
            response = (
                f"🐾 Зундамон нежно гладит "
                f"{target_name}, нанода 💚"
            )

        await message.reply(
            zunda_text(response)
        )
        return

    if action in ("забыть", "очиститьпамять"):
        if not is_admin(user_id):
            await message.reply(
                zunda_text(
                    "❗ Очищать общую память чата "
                    "может только администратор, нанода 🫛"
                )
            )
            return

        db_execute(
            "DELETE FROM ai_chat_history WHERE chat_id=?",
            (message.chat.id,)
        )

        db_commit()

        await message.reply(
            zunda_text(
                "🧹 Общая память ИИ этого чата очищена, "
                "начнём новую историю, нанода 💚"
            )
        )
        return

    if action in ("монетка", "орел", "орёл"):
        await message.reply(
            zunda_text(
                random.choice([
                    "💲 Орёл, нанода 🫛",
                    "💲 Решка, нанода 🫛"
                ])
            )
        )
        return

    if action in ("ии", "ai"):
        if not arg:
            await message.reply(
                zunda_text(
                    "❗ Напиши вопрос после команды: "
                    "зунда ии привет 🫛"
                )
            )
        else:
            speaker = (
                message.from_user.full_name
                or message.from_user.username
                or "Участник"
            )

            answer = await get_gemini_answer(
                message.chat.id,
                arg,
                speaker
            )

            await message.reply(answer)

        return

    # Новости
    if action in ("новости", "news"):
        news = await get_news(arg)
        await message.reply(news, disable_web_page_preview=True)
        return

    if action == "стоп":
        await message.reply(
            zunda_text(
                "💚 Хорошо, остановились, нанода 🫛"
            )
        )
        return

    if action in ("арт", "арты"):
        await send_media(
            bot,
            message,
            "art",
            arg,
            allow_reward=not bool(arg)
        )
        return

    if action in ("песня", "музыка"):
        await send_media(
            bot,
            message,
            "song",
            arg,
            allow_reward=False
        )
        return

    if action == "стикеры":
        rows = db_fetchall(
            """
            SELECT key
            FROM bot_settings
            WHERE key LIKE ?
            ORDER BY key
            """,
            ("sticker:%",)
        )

        names = [
            row["key"].split(":", 1)[1]
            for row in rows
        ]

        body = (
            "\n".join(names)
            if names
            else "Пока нет, нанода 🫛"
        )

        await message.reply(
            zunda_text(
                f"💚 Сохранённые стикеры:\n{body}"
            )
        )
        return

    if action == "установить":
        if not is_admin(user_id):
            await message.reply(
                zunda_text(
                    "❗ Эта команда только для админов, нанода 🫛"
                )
            )
            return

        if not arg:
            await message.reply(
                zunda_text(
                    "❗ Ответь на стикер командой: "
                    "зунда установить НАЗВАНИЕ 🫛"
                )
            )
            return

        reply = message.reply_to_message

        if not reply or not reply.sticker:
            await message.reply(
                zunda_text(
                    "❗ Нужно ответить именно на сообщение "
                    "со стикером, нанода 🫛"
                )
            )
            return

        sticker_name = arg.lower()

        set_setting(
            "sticker:" + sticker_name,
            reply.sticker.file_id
        )

        await archive_message_to_channel(
            bot,
            reply,
            f"sticker:{sticker_name}"
        )

        saved = await save_catalog_to_disk()

        disk_note = (
            " и на Яндекс Диск"
            if saved
            else ""
        )

        await message.reply(
            zunda_text(
                f"✅ Стикер «{arg}» сохранён"
                f"{disk_note}, нанода 🫛"
            )
        )
        return

    if action == "удалить" and arg.lower().startswith("стикер "):
        if not is_admin(user_id):
            await message.reply(
                zunda_text(
                    "❗ Эта команда только для админов, нанода 🫛"
                )
            )
            return

        name = arg.split(maxsplit=1)[1].strip().lower()

        db_execute(
            "DELETE FROM bot_settings WHERE key=?",
            ("sticker:" + name,)
        )

        db_commit()

        await save_catalog_to_disk()

        await message.reply(
            zunda_text(
                f"✅ Стикер «{name}» удалён, нанода 🫛"
            )
        )
        return

    if action == "добавить":
        if not is_admin(user_id):
            await message.reply(
                zunda_text(
                    "❗ Добавлять материалы могут "
                    "только админы, нанода 🫛"
                )
            )
            return

        parts = arg.split(maxsplit=2)

        if (
            len(parts) < 2
            or parts[0].lower() not in ("арт", "песню")
        ):
            await message.reply(
                zunda_text(
                    "❗ Формат: зунда добавить арт "
                    "[редкость] НАЗВАНИЕ или "
                    "зунда добавить песню НАЗВАНИЕ 🫛"
                )
            )
            return

        kind = (
            "art"
            if parts[0].lower() == "арт"
            else "song"
        )

        rarity = "Обычный"
        reward = 5

        if (
            kind == "art"
            and len(parts) == 3
            and parts[1].lower() in RARITIES
        ):
            rarity_key = parts[1].lower()
            rarity = RARITY_CANONICAL[rarity_key]
            reward = RARITIES[rarity_key]
            name = parts[2].strip()
        else:
            name = " ".join(parts[1:]).strip()

        if not name:
            await message.reply(
                zunda_text(
                    "❗ Укажи название материала "
                    "после команды, нанода 🫛"
                )
            )
            return

        reply = message.reply_to_message
        source_msg = reply or message

        file_id = None

        if kind == "art":
            if source_msg.photo:
                file_id = source_msg.photo[-1].file_id

            elif (
                source_msg.document
                and (source_msg.document.mime_type or "").startswith("image/")
            ):
                file_id = source_msg.document.file_id

        else:
            if source_msg.audio:
                file_id = source_msg.audio.file_id

            elif (
                source_msg.document
                and (source_msg.document.mime_type or "").startswith("audio/")
            ):
                file_id = source_msg.document.file_id

        if not file_id:
            await message.reply(
                zunda_text(
                    "❗ Прикрепи фото или аудио с подписью "
                    "команды либо ответь на них, нанода 🫛"
                )
            )
            return

        archive_msg_id = await archive_message_to_channel(
            bot,
            source_msg,
            f"{kind}:{name}"
        )

        if USE_POSTGRES:
            db_execute(
                """
                INSERT INTO media(
                    kind, name, file_id, owner_id,
                    rarity, reward, archive_message_id
                )
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(kind, name) DO UPDATE SET
                    file_id=EXCLUDED.file_id,
                    owner_id=EXCLUDED.owner_id,
                    rarity=EXCLUDED.rarity,
                    reward=EXCLUDED.reward,
                    archive_message_id=CASE
                        WHEN EXCLUDED.archive_message_id != 0
                        THEN EXCLUDED.archive_message_id
                        ELSE media.archive_message_id
                    END
                """,
                (
                    kind,
                    name,
                    file_id,
                    user_id,
                    rarity,
                    reward,
                    archive_msg_id
                )
            )
        else:
            db_execute(
                """
                INSERT INTO media(
                    kind, name, file_id, owner_id,
                    rarity, reward, archive_message_id
                )
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(kind, name) DO UPDATE SET
                    file_id=excluded.file_id,
                    owner_id=excluded.owner_id,
                    rarity=excluded.rarity,
                    reward=excluded.reward,
                    archive_message_id=CASE
                        WHEN excluded.archive_message_id != 0
                        THEN excluded.archive_message_id
                        ELSE media.archive_message_id
                    END
                """,
                (
                    kind,
                    name,
                    file_id,
                    user_id,
                    rarity,
                    reward,
                    archive_msg_id
                )
            )

        db_commit()

        saved = await save_catalog_to_disk()

        cloud_note = (
            " и на Яндекс Диск"
            if saved
            else ""
        )

        if archive_msg_id:
            cloud_note += " + архив в ТГ"

        if kind == "art":
            await message.reply(
                zunda_text(
                    f"✅ Арт «{name}» добавлен{cloud_note} "
                    f"(редкость: {rarity}, "
                    f"награда: {reward} 💲), нанода 🫛"
                )
            )
        else:
            await message.reply(
                zunda_text(
                    f"✅ Песня «{name}» добавлена"
                    f"{cloud_note}, нанода 🫛"
                )
            )

        return

    if action == "редкость":
        if not is_admin(user_id):
            await message.reply(
                zunda_text(
                    "❗ Назначать редкость могут "
                    "только админы, нанода 🫛"
                )
            )
            return

        parts = arg.rsplit(maxsplit=1)

        if (
            len(parts) != 2
            or parts[1].lower() not in RARITIES
        ):
            await message.reply(
                zunda_text(
                    "❗ Формат: зунда редкость НАЗВАНИЕ "
                    "обычный/необычный/редкий/эпический/"
                    "легендарный 🫛"
                )
            )
            return

        name = parts[0]
        rarity_key = parts[1].lower()

        rarity = RARITY_CANONICAL[rarity_key]
        reward = RARITIES[rarity_key]

        rowcount = db_execute(
            """
            UPDATE media
            SET rarity=?, reward=?
            WHERE kind='art' AND lower(name)=lower(?)
            """,
            (rarity, reward, name)
        )

        db_commit()

        if rowcount:
            await save_catalog_to_disk()

            await message.reply(
                zunda_text(
                    f"✅ Арту «{name}» назначена "
                    f"редкость «{rarity}» "
                    f"(+{reward} 💲), нанода 🫛"
                )
            )
        else:
            await message.reply(
                zunda_text(
                    "❗ Арт с таким названием не найден, нанода 🫛"
                )
            )

        return

    if action == "удалить":
        if not is_admin(user_id):
            await message.reply(
                zunda_text(
                    "❗ Удалять материалы могут "
                    "только админы, нанода 🫛"
                )
            )
            return

        parts = arg.split(maxsplit=1)

        if (
            len(parts) != 2
            or parts[0].lower() not in ("арт", "песню")
        ):
            await message.reply(
                zunda_text(
                    "❗ Формат: зунда удалить арт НАЗВАНИЕ "
                    "или зунда удалить песню НАЗВАНИЕ 🫛"
                )
            )
            return

        kind = (
            "art"
            if parts[0].lower() == "арт"
            else "song"
        )

        rowcount = db_execute(
            """
            DELETE FROM media
            WHERE kind=? AND lower(name)=lower(?)
            """,
            (kind, parts[1])
        )

        db_commit()

        if rowcount:
            await save_catalog_to_disk()

            await message.reply(
                zunda_text(
                    "✅ Материал удалён, нанода 🫛"
                )
            )
        else:
            await message.reply(
                zunda_text(
                    "❗ Материал не найден, нанода 🫛"
                )
            )

        return

    if action in ("реп", "репутация"):
        if (
            not message.reply_to_message
            or not message.reply_to_message.from_user
        ):
            await message.reply(
                zunda_text(
                    "❗ Ответь на сообщение пользователя "
                    "командой: зунда реп 🫛"
                )
            )
            return

        target_id = message.reply_to_message.from_user.id

        if target_id == user_id:
            await message.reply(
                zunda_text(
                    "❗ Себе репутацию поднимать нельзя, нанода 🫛"
                )
            )
            return

        ensure_user(
            target_id,
            message.reply_to_message.from_user.username or ""
        )

        db_execute(
            """
            UPDATE users
            SET reputation=reputation+1
            WHERE user_id=?
            """,
            (target_id,)
        )

        db_commit()

        await message.reply(
            zunda_text(
                "💚 Репутация повышена, нанода 🫛"
            )
        )
        return

    sticker_id = get_setting(
        "sticker:" + action.lower()
    )

    if sticker_id:
        await message.reply_sticker(sticker_id)
        return


async def main():
    global _bot_user_id

    if not BOT_TOKEN:
        raise RuntimeError(
            "Не задан BOT_TOKEN в переменных окружения"
        )

    init_db()

    await restore_catalog_from_disk()

    bot = Bot(token=BOT_TOKEN)

    me = await bot.get_me()
    _bot_user_id = me.id

    logging.info(
        "Бот @%s (ID %s) запущен, админов: %s",
        me.username,
        me.id,
        len(ADMIN_IDS)
    )

    dp = Dispatcher()

    # Регистрируем обработчик для всех типов сообщений.
    dp.message.register(
        handle_message
    )

    try:
        logging.info("Запускаю Telegram long polling")

        await dp.start_polling(
            bot,
            polling_timeout=30,
            backoff_config=BackoffConfig(
                min_delay=1.0,
                max_delay=30.0,
                factor=1.5,
                jitter=0.2
            ),
            handle_as_tasks=True,
            handle_signals=True,
            close_bot_session=False
        )

    except asyncio.CancelledError:
        logging.info(
            "Polling отменён — завершаю работу"
        )
        raise

    except Exception:
        logging.exception(
            "Polling завершился с критической ошибкой"
        )
        raise

    finally:
        logging.info("Закрываю ресурсы бота")

        await bot.session.close()
        db_close()


if __name__ == "__main__":
    asyncio.run(main())
