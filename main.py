import asyncio
import json
import logging
import os
import random
import re
import sqlite3
import tempfile
from collections import deque
from pathlib import Path
import xml.etree.ElementTree as ET
from datetime import date
from typing import Any
from urllib.parse import quote, urlparse, parse_qs

import aiohttp
from aiogram import Bot, Dispatcher
from aiogram.types import Message, FSInputFile
from aiogram.utils.backoff import BackoffConfig

logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
GROQ_API_KEY = os.getenv("GROQ_API_KEY", "").strip()
GROQ_MODEL = os.getenv("GROQ_MODEL", "openai/gpt-oss-120b").strip()
AI_PRIMARY = os.getenv("AI_PRIMARY", "groq").strip().lower()
DATABASE = os.getenv("DATABASE_PATH", "zundamon.db")
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()

YANDEX_DISK_TOKEN = os.getenv("YANDEX_DISK_TOKEN", "").strip()
YANDEX_DISK_PATH = os.getenv(
    "YANDEX_DISK_PATH", "app:/zundamon/catalog.json"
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


# Разнообразие зелёных эмодзи в ответах ИИ.
GREEN_EMOJI = (
    "💚", "🟢", "🟩", "🫛", "🌿", "🍀", "🌱", "🍃", "🌳", "🌲",
    "🌵", "🌴", "🪴", "🍏", "🥝", "🥑", "🥦", "🥒", "🥬", "🫑",
    "🌶️", "🐸", "🐊", "🐢", "🦎", "🐍", "🐛", "🦜", "🦚", "🦖",
    "🐲", "🐉", "🦗", "🪲", "🦠", "🧩", "♻️", "☘️", "🎍", "🍐"
)

_recent_emoji: dict[int, deque] = {}


def diversify_emoji(chat_id: int, text: str) -> str:
    """Не повторяем недавно использованные зелёные эмодзи в ответах ИИ."""
    recent = _recent_emoji.setdefault(chat_id, deque(maxlen=8))

    pattern = re.compile(
        "|".join(
            re.escape(e)
            for e in sorted(GREEN_EMOJI, key=len, reverse=True)
        )
    )

    used = set()

    def replace(match):
        emoji = match.group(0)

        if emoji in recent or emoji in used:
            available = [
                e for e in GREEN_EMOJI
                if e not in recent and e not in used
            ]

            if available:
                emoji = random.choice(available)

        used.add(emoji)
        recent.append(emoji)
        return emoji

    return pattern.sub(replace, text)


def zunda_text(text: str) -> str:
    cleaned = re.sub(r"(?<!\.)\.(?=\s|$|\n)", "", text)
    cleaned = re.sub(r"\n[ \t]*\n(?:[ \t]*\n)+", "\n\n", cleaned)
    return cleaned.strip()


RARITIES = {
    "обычный": 5, "обычная": 5,
    "необычный": 10, "необычная": 10,
    "редкий": 25, "редкая": 25,
    "эпический": 50, "эпическая": 50,
    "легендарный": 100, "легендарная": 100,
}

RARITY_CANONICAL = {
    "обычный": "Обычный", "обычная": "Обычный",
    "необычный": "Необычный", "необычная": "Необычный",
    "редкий": "Редкий", "редкая": "Редкий",
    "эпический": "Эпический", "эпическая": "Эпический",
    "легендарный": "Легендарный", "легендарная": "Легендарный",
}

USE_POSTGRES = bool(DATABASE_URL)

_pg_conn = None
_sqlite_conn: sqlite3.Connection | None = None
_bot_user_id: int | None = None
_bot_username: str = ""

_yd_lock = asyncio.Lock()
_ai_chat_locks: dict[int, asyncio.Lock] = {}
_game_states: dict[int, dict[str, Any]] = {}

# Акинатор: отдельная игра для каждого участника в каждом чате.
_akinator_states: dict[tuple[int, int], dict[str, Any]] = {}


def get_ai_chat_lock(chat_id: int) -> asyncio.Lock:
    if chat_id not in _ai_chat_locks:
        _ai_chat_locks[chat_id] = asyncio.Lock()

    return _ai_chat_locks[chat_id]


def yd_enabled() -> bool:
    return bool(YANDEX_DISK_TOKEN and YANDEX_DISK_PATH)


def _yd_headers() -> dict[str, str]:
    return {"Authorization": f"OAuth {YANDEX_DISK_TOKEN}"}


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

    cur = _get_sqlite_conn().execute(sql, params)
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

    row = _get_sqlite_conn().execute(sql, params).fetchone()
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
                return [dict(row) for row in cur.fetchall()]
        except Exception:
            pg.rollback()
            raise

    rows = _get_sqlite_conn().execute(sql, params).fetchall()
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
                    media_id INTEGER NOT NULL REFERENCES media(id)
                    ON DELETE CASCADE,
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
                CREATE INDEX IF NOT EXISTS idx_ai_chat_history_chat_id_id
                ON ai_chat_history(chat_id, id DESC)
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_messages (
                    id BIGSERIAL PRIMARY KEY,
                    chat_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    username TEXT DEFAULT '',
                    full_name TEXT DEFAULT '',
                    content TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)

            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_chat_messages_chat_id_id
                ON chat_messages(chat_id, id DESC)
            """)

            cur.execute("""
                ALTER TABLE media
                ADD COLUMN IF NOT EXISTS archive_message_id BIGINT DEFAULT 0
            """)

        pg.commit()
        logging.info("База данных: PostgreSQL")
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

        CREATE INDEX IF NOT EXISTS idx_ai_chat_history_chat_id_id
        ON ai_chat_history(chat_id, id DESC);

        CREATE TABLE IF NOT EXISTS chat_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            username TEXT DEFAULT '',
            full_name TEXT DEFAULT '',
            content TEXT NOT NULL,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        );

        CREATE INDEX IF NOT EXISTS idx_chat_messages_chat_id_id
        ON chat_messages(chat_id, id DESC);
    """)

    columns = {
        row["name"]
        for row in conn.execute("PRAGMA table_info(media)").fetchall()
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
    logging.info("База данных: SQLite (%s)", DATABASE)


def ensure_user(user_id: int, username: str = ""):
    if USE_POSTGRES:
        db_execute("""
            INSERT INTO users(user_id, username)
            VALUES(?, ?)
            ON CONFLICT(user_id) DO NOTHING
        """, (user_id, username or ""))
    else:
        db_execute("""
            INSERT OR IGNORE INTO users(user_id, username)
            VALUES(?, ?)
        """, (user_id, username or ""))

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
        db_execute("""
            INSERT INTO bot_settings(key, value)
            VALUES(?, ?)
            ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value
        """, (key, value))
    else:
        db_execute("""
            INSERT INTO bot_settings(key, value)
            VALUES(?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
        """, (key, value))

    db_commit()


# =========================
# СОХРАНЕНИЕ СООБЩЕНИЙ ЧАТА
# =========================

def save_chat_message(message: Message, content: str) -> int | None:
    """Сохраняет обычное сообщение участника для последующего пересказа."""

    if not message.from_user or not content.strip():
        return None

    db_execute("""
        INSERT INTO chat_messages(
            chat_id, user_id, username, full_name, content
        )
        VALUES(?, ?, ?, ?, ?)
    """, (
        message.chat.id,
        message.from_user.id,
        message.from_user.username or "",
        message.from_user.full_name or "",
        content.strip()[:4000]
    ))

    row = db_fetchone(
        "SELECT MAX(id) AS id FROM chat_messages WHERE chat_id=?",
        (message.chat.id,)
    )

    db_commit()

    return int(row["id"]) if row and row["id"] is not None else None


def get_chat_messages_after_user_last_message(
    chat_id: int,
    user_id: int,
    limit: int = 150
) -> list[dict[str, Any]]:
    """
    Берёт сообщения после последнего сохранённого сообщения заказчика.
    Саму команду пересказа мы в таблицу не сохраняем.
    """

    last_user_message = db_fetchone("""
        SELECT id FROM chat_messages
        WHERE chat_id=? AND user_id=?
        ORDER BY id DESC LIMIT 1
    """, (chat_id, user_id))

    if last_user_message:
        last_id = int(last_user_message["id"])

        rows = db_fetchall("""
            SELECT username, full_name, content
            FROM chat_messages
            WHERE chat_id=? AND id>?
            ORDER BY id ASC LIMIT ?
        """, (chat_id, last_id, limit))

        return rows

    return db_fetchall("""
        SELECT username, full_name, content
        FROM chat_messages
        WHERE chat_id=?
        ORDER BY id DESC LIMIT ?
    """, (chat_id, limit))


async def call_gemini_text(
    system_prompt: str,
    user_prompt: str,
    max_tokens: int = 1200
) -> str:
    if not GEMINI_API_KEY:
        raise RuntimeError("Не задан GEMINI_API_KEY")

    from openai import AsyncOpenAI

    async with AsyncOpenAI(
        api_key=GEMINI_API_KEY,
        base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
        timeout=60.0,
        max_retries=2
    ) as client:

        response = await client.chat.completions.create(
            model=GEMINI_MODEL,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt}
            ],
            max_tokens=max_tokens
        )

    content = response.choices[0].message.content if response.choices else ""

    if not content or not str(content).strip():
        raise RuntimeError("Gemini вернул пустой ответ")

    return zunda_text(str(content))
async def summarize_chat(message: Message):
    if not GEMINI_API_KEY:
        await message.reply(
            "❗ Для пересказа нужен GEMINI_API_KEY, нанода 🫛"
        )
        return

    rows = get_chat_messages_after_user_last_message(
        message.chat.id,
        message.from_user.id if message.from_user else 0
    )

    if not rows:
        await message.reply(
            "💚 Пока нет сообщений для пересказа. "
            "Напишите немного в чате, а потом повторите команду, нанода 🫛"
        )
        return

    lines = []

    for row in rows:
        name = row["full_name"] or row["username"] or "Участник"
        lines.append(f"{name}: {row['content']}")

    transcript = "\n".join(lines)[:30000]

    try:
        summary = await call_gemini_text(
            "Ты помощник, который кратко и точно пересказывает переписки. "
            "Выделяй главные темы, решения, вопросы и важные договорённости. "
            "Не выдумывай факты. Не приписывай слова не тем участникам. "
            "Пиши по-русски, понятно и структурированно.",
            "Перескажи эту переписку. Если сообщений мало, просто кратко "
            "объясни, о чём говорили:\n\n" + transcript,
            max_tokens=1300
        )

        await message.reply(
            zunda_text("📝 Пересказ чата:\n\n" + summary)
        )

    except Exception:
        logging.exception("Ошибка пересказа чата")
        await message.reply(
            "❗ Не получилось пересказать чат. "
            "Проверь настройки ИИ, нанода 🫛"
        )


# =========================
# ПЕРЕСКАЗ ВИДЕО YOUTUBE
# =========================

def extract_youtube_video_id(url: str) -> str | None:
    try:
        parsed = urlparse(url.strip())
        host = parsed.netloc.lower().replace("www.", "")

        if host == "youtu.be":
            video_id = parsed.path.strip("/").split("/")[0]
            return video_id or None

        if host in (
            "youtube.com",
            "m.youtube.com",
            "music.youtube.com"
        ):
            if parsed.path == "/watch":
                return parse_qs(parsed.query).get("v", [None])[0]

            match = re.match(
                r"^/(shorts|embed|live)/([^/?]+)",
                parsed.path
            )

            if match:
                return match.group(2)

    except Exception:
        return None

    return None


def fetch_youtube_transcript(video_id: str) -> str:
    """
    Поддерживает актуальный youtube-transcript-api и старый API.
    Функция синхронная, вызывается через asyncio.to_thread.
    """
    from youtube_transcript_api import YouTubeTranscriptApi

    # Новый интерфейс библиотеки
    try:
        api = YouTubeTranscriptApi()
        transcript = api.fetch(video_id, languages=["ru", "en"])
        snippets = getattr(transcript, "snippets", transcript)

        parts = []

        for item in snippets:
            if isinstance(item, dict):
                text = item.get("text", "")
            else:
                text = getattr(item, "text", "")

            if text:
                parts.append(str(text))

        if parts:
            return " ".join(parts)

    except Exception:
        pass

    # Совместимость со старым интерфейсом
    try:
        result = YouTubeTranscriptApi.get_transcript(
            video_id,
            languages=["ru", "en"]
        )

        return " ".join(
            str(item.get("text", ""))
            for item in result
            if item.get("text")
        )

    except Exception as exc:
        raise RuntimeError(
            "Не удалось получить субтитры. Возможно, они отключены "
            "или видео недоступно для получения транскрипта."
        ) from exc


async def summarize_video_url(url: str) -> str:
    if not GEMINI_API_KEY:
        return (
            "❗ Для пересказа видео нужен GEMINI_API_KEY, нанода 🫛"
        )

    video_id = extract_youtube_video_id(url)

    if not video_id:
        return (
            "❗ Пока я умею пересказывать YouTube-ссылки. "
            "Проверь ссылку и попробуй снова, нанода 🫛"
        )

    try:
        transcript = await asyncio.to_thread(
            fetch_youtube_transcript,
            video_id
        )

        transcript = re.sub(r"\s+", " ", transcript).strip()

        if len(transcript) < 100:
            return (
                "❗ В субтитрах слишком мало текста для пересказа. "
                "Возможно, видео почти без речи, нанода 🫛"
            )

        transcript = transcript[:45000]

        summary = await call_gemini_text(
            "Ты анализируешь расшифровку видеоролика. "
            "Составь точный и полезный пересказ на русском языке. "
            "Выдели основную мысль, ключевые моменты и выводы. "
            "Не добавляй того, чего нет в расшифровке. "
            "Если текст обрывается, не делай вид, что просмотрел весь ролик.",
            "Перескажи видео по его субтитрам:\n\n" + transcript,
            max_tokens=1500
        )

        return zunda_text("🎬 Пересказ видео:\n\n" + summary)

    except ImportError:
        return (
            "❗ Не установлен youtube-transcript-api. "
            "Добавь его в requirements.txt, нанода 🫛"
        )

    except Exception as exc:
        logging.exception("Ошибка пересказа YouTube-видео")
        return zunda_text(
            f"❗ Не удалось пересказать видео: {str(exc)[:250]}"
        )
# =========================
# АКИНАТОР
# =========================

async def get_akinator_step(
    state: dict[str, Any]
) -> dict[str, str]:

    answers = state.get("answers", [])

    history = "\n".join(
        f"Вопрос: {item['question']}\n"
        f"Ответ: {item['answer']}"
        for item in answers
    ) or "Ответов пока нет"

    prompt = (
        "Ты играешь в Акинатора. Твоя задача — угадать персонажа, "
        "которого загадал пользователь. Персонаж может быть реальным "
        "человеком, вымышленным героем, животным или предметом.\n"
        "Задавай по одному полезному вопросу, на который можно ответить "
        "да, нет, не знаю, скорее да или скорее нет.\n"
        "После достаточного количества ответов попробуй угадать.\n"
        "Верни СТРОГО JSON без Markdown:\n"
        '{"type":"question","text":"Твой вопрос?"}\n'
        "или\n"
        '{"type":"guess","text":"Это ...?"}\n'
        "Не задавай вопрос, на который уже ответили. "
        "Если ответов 10 или больше, предпочитай догадку.\n\n"
        f"Количество ответов: {len(answers)}\n"
        f"История:\n{history}"
    )

    raw = await call_gemini_text(
        "Ты — движок игры Акинатор. "
        "Отвечай только корректным JSON.",
        prompt,
        max_tokens=250
    )

    # Убираем возможные Markdown-ограждения.
    raw = re.sub(
        r"^```(?:json)?\s*|\s*```$",
        "",
        raw.strip(),
        flags=re.I
    )

    try:
        data = json.loads(raw)

        kind = str(data.get("type", "question")).lower()
        text = str(data.get("text", "")).strip()

        if kind not in ("question", "guess") or not text:
            raise ValueError("Некорректный ответ модели")

        return {
            "type": kind,
            "text": text
        }

    except Exception:
        logging.warning(
            "Акинатор получил некорректный JSON: %s",
            raw
        )

        return {
            "type": "question",
            "text": "Персонаж существует в реальном мире?"
        }


async def start_akinator(message: Message):
    if not message.from_user:
        return

    if not GEMINI_API_KEY:
        await message.reply(
            "❗ Для Акинатора нужен GEMINI_API_KEY, нанода 🫛"
        )
        return

    key = (message.chat.id, message.from_user.id)

    state = {
        "answers": [],
        "last_question": ""
    }

    _akinator_states[key] = state

    try:
        step = await get_akinator_step(state)
        state["last_question"] = step["text"]

        await message.reply(
            "🧞 Зундамон начинает угадывать!\n\n"
            + step["text"]
            + "\n\n"
            "Отвечай: зунда да / зунда нет / зунда не знаю\n"
            "Можно также: зунда скорее да / зунда скорее нет\n"
            "Остановить игру: зунда акинатор стоп"
        )

    except Exception:
        logging.exception("Не удалось запустить Акинатора")
        _akinator_states.pop(key, None)

        await message.reply(
            "❗ Акинатор сейчас не отвечает, "
            "попробуй позже, нанода 🫛"
        )


async def akinator_answer(message: Message, answer: str):
    if not message.from_user:
        return

    key = (message.chat.id, message.from_user.id)
    state = _akinator_states.get(key)

    if not state:
        await message.reply(
            "❗ Сначала начни игру: зунда акинатор 🫛"
        )
        return

    normalized = answer.strip().lower()

    aliases = {
        "да": "Да",
        "нет": "Нет",
        "не знаю": "Не знаю",
        "незнаю": "Не знаю",
        "скорее да": "Скорее да",
        "скорее нет": "Скорее нет",
        "возможно": "Не знаю",
    }

    if normalized not in aliases:
        await message.reply(
            "❗ Ответь «да», «нет», «не знаю», "
            "«скорее да» или «скорее нет», нанода 🫛"
        )
        return

    if not state.get("last_question"):
        await message.reply(
            "❗ Начни новую игру: зунда акинатор 🫛"
        )
        _akinator_states.pop(key, None)
        return

    state["answers"].append({
        "question": state["last_question"],
        "answer": aliases[normalized]
    })

    try:
        step = await get_akinator_step(state)

        if step["type"] == "guess":
            state["last_question"] = step["text"]

            await message.reply(
                "🧞 Кажется, я догадалась!\n\n"
                + step["text"]
                + "\n\n"
                "Если угадала — напиши «зунда да»\n"
                "Если нет — напиши «зунда нет»"
            )

        else:
            state["last_question"] = step["text"]

            await message.reply(
                "🧞 " + step["text"]
                + "\n\n"
                "Ответь: зунда да / зунда нет / зунда не знаю"
            )

    except Exception:
        logging.exception("Ошибка хода Акинатора")

        await message.reply(
            "❗ Не получилось продолжить игру, "
            "попробуй ещё раз, нанода 🫛"
        )


# =========================
# ЯНДЕКС ДИСК
# =========================
def build_disk_payload() -> dict[str, Any]:
    media_rows = db_fetchall("""
        SELECT id, kind, name, file_id, owner_id,
               rarity, reward, archive_message_id
        FROM media ORDER BY id
    """)

    claim_rows = db_fetchall("""
        SELECT mc.user_id, m.kind, m.name
        FROM media_claims mc
        JOIN media m ON m.id = mc.media_id
    """)

    claims_map: dict[tuple[str, str], list[int]] = {}

    for row in claim_rows:
        key = (row["kind"], row["name"].lower())
        claims_map.setdefault(key, []).append(int(row["user_id"]))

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
                row["reward"] if row["reward"] is not None else 5
            ),
            "archive_message_id": int(row["archive_message_id"] or 0),
            "claimed_by": sorted(set(claims_map.get(key, []))),
        })

    sticker_rows = db_fetchall("""
        SELECT key, value FROM bot_settings
        WHERE key LIKE ? ORDER BY key
    """, ("sticker:%",))

    stickers = {
        row["key"].split(":", 1)[1]: row["value"]
        for row in sticker_rows
    }

    return {
        "version": 1,
        "media": media_items,
        "stickers": stickers
    }


def apply_disk_payload(payload: dict[str, Any]):
    for item in payload.get("media") or []:
        kind = str(item.get("kind", "")).strip()
        name = str(item.get("name", "")).strip()
        file_id = str(item.get("file_id", "")).strip()

        if not kind or not name or not file_id:
            continue

        owner_id = int(item.get("owner_id") or 0)
        rarity = str(item.get("rarity") or "Обычный")
        reward = int(
            item.get("reward") if item.get("reward") is not None else 5
        )
        archive_msg_id = int(item.get("archive_message_id") or 0)

        if USE_POSTGRES:
            db_execute("""
                INSERT INTO media(
                    kind, name, file_id, owner_id, rarity,
                    reward, archive_message_id
                )
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(kind, name) DO UPDATE SET
                    file_id=EXCLUDED.file_id,
                    owner_id=CASE WHEN EXCLUDED.owner_id != 0
                        THEN EXCLUDED.owner_id ELSE media.owner_id END,
                    rarity=EXCLUDED.rarity,
                    reward=EXCLUDED.reward,
                    archive_message_id=CASE
                        WHEN EXCLUDED.archive_message_id != 0
                        THEN EXCLUDED.archive_message_id
                        ELSE media.archive_message_id END
            """, (
                kind, name, file_id, owner_id,
                rarity, reward, archive_msg_id
            ))
        else:
            db_execute("""
                INSERT INTO media(
                    kind, name, file_id, owner_id, rarity,
                    reward, archive_message_id
                )
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(kind, name) DO UPDATE SET
                    file_id=excluded.file_id,
                    owner_id=CASE WHEN excluded.owner_id != 0
                        THEN excluded.owner_id ELSE media.owner_id END,
                    rarity=excluded.rarity,
                    reward=excluded.reward,
                    archive_message_id=CASE
                        WHEN excluded.archive_message_id != 0
                        THEN excluded.archive_message_id
                        ELSE media.archive_message_id END
            """, (
                kind, name, file_id, owner_id,
                rarity, reward, archive_msg_id
            ))

        media_row = db_fetchone(
            "SELECT id FROM media WHERE kind=? AND lower(name)=lower(?)",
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
                    db_execute("""
                        INSERT INTO media_claims(user_id, media_id)
                        VALUES(?, ?) ON CONFLICT DO NOTHING
                    """, (uid_int, media_row["id"]))
                else:
                    db_execute("""
                        INSERT OR IGNORE INTO media_claims(
                            user_id, media_id
                        )
                        VALUES(?, ?)
                    """, (uid_int, media_row["id"]))

    for sticker_name, sticker_file_id in (
        payload.get("stickers") or {}
    ).items():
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
    paths = []
    cur = ""

    for part in parts:
        cur = f"{cur}/{part}" if cur else part
        paths.append(prefix + cur)

    return paths


async def _ensure_disk_parent_dirs(session: aiohttp.ClientSession):
    for folder in _parent_disk_paths(YANDEX_DISK_PATH):
        async with session.put(
            YANDEX_DISK_API,
            params={"path": folder},
            headers=_yd_headers()
        ) as resp:
            if resp.status not in (200, 201, 409):
                logging.warning(
                    "Яндекс Диск mkdir %s -> %s: %s",
                    folder, resp.status, await resp.text()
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
                raise RuntimeError(
                    f"Яндекс Диск download {resp.status}: "
                    f"{await resp.text()}"
                )

            data = await resp.json()
            href = data.get("href")

            if not href:
                return None

        async with session.get(href) as file_resp:
            if file_resp.status != 200:
                raise RuntimeError(
                    f"Яндекс Диск file fetch {file_resp.status}: "
                    f"{await file_resp.text()}"
                )

            parsed = json.loads(await file_resp.text())
            return parsed if isinstance(parsed, dict) else None


async def upload_catalog_to_disk(payload: dict[str, Any]):
    if not yd_enabled():
        return

    raw_bytes = json.dumps(
        payload, ensure_ascii=False, indent=2
    ).encode("utf-8")

    timeout = aiohttp.ClientTimeout(total=25)

    async with aiohttp.ClientSession(timeout=timeout) as session:
        await _ensure_disk_parent_dirs(session)

        async with session.get(
            f"{YANDEX_DISK_API}/upload",
            params={"path": YANDEX_DISK_PATH, "overwrite": "true"},
            headers=_yd_headers()
        ) as resp:
            if resp.status != 200:
                raise RuntimeError(
                    f"Яндекс Диск upload link {resp.status}: "
                    f"{await resp.text()}"
                )

            data = await resp.json()
            href = data.get("href")

            if not href:
                raise RuntimeError(
                    "Яндекс Диск не вернул ссылку загрузки"
                )

        async with session.put(href, data=raw_bytes) as put_resp:
            if put_resp.status not in (200, 201, 202):
                raise RuntimeError(
                    f"Яндекс Диск PUT {put_resp.status}: "
                    f"{await put_resp.text()}"
                )


async def save_catalog_to_disk() -> bool:
    if not yd_enabled():
        return False

    async with _yd_lock:
        try:
            await upload_catalog_to_disk(build_disk_payload())
            return True

        except Exception:
            logging.exception(
                "Не удалось сохранить каталог на Яндекс Диск"
            )
            return False


async def restore_catalog_from_disk() -> bool:
    if not yd_enabled():
        logging.info("Яндекс Диск не настроен")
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
                "Каталог восстановлен: медиа=%s, стикеров=%s",
                len(payload.get("media") or []),
                len(payload.get("stickers") or {})
            )

            return True

        except Exception:
            logging.exception(
                "Не удалось скачать каталог с Яндекс Диска"
            )
            return False


def schedule_disk_sync():
    if yd_enabled():
        asyncio.create_task(save_catalog_to_disk())


async def is_storage_channel_valid(bot: Bot) -> bool:
    if not STORAGE_CHANNEL_ID:
        return False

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
            "Не удалось скопировать материал в архивный канал"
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


def add_ai_chat_message(chat_id: int, role: str, content: str):
    content = (content or "").strip()[:4000]

    if not content:
        return

    db_execute("""
        INSERT INTO ai_chat_history(chat_id, role, content)
        VALUES(?, ?, ?)
    """, (chat_id, role, content))

    db_execute("""
        DELETE FROM ai_chat_history
        WHERE chat_id=?
        AND id NOT IN (
            SELECT id FROM ai_chat_history
            WHERE chat_id=?
            ORDER BY id DESC LIMIT 100
        )
    """, (chat_id, chat_id))

    db_commit()


def get_ai_chat_history(
    chat_id: int,
    limit: int = 24
) -> list[dict[str, str]]:

    rows = db_fetchall("""
        SELECT role, content FROM ai_chat_history
        WHERE chat_id=?
        ORDER BY id DESC LIMIT ?
    """, (chat_id, limit))

    rows.reverse()
    return rows


async def get_gemini_answer(
    chat_id: int,
    prompt: str,
    speaker_name: str
) -> str:

    if not GEMINI_API_KEY and not GROQ_API_KEY:
        return zunda_text("❗ Добавь GROQ_API_KEY или GEMINI_API_KEY в Render, нанода 🫛")

    async with get_ai_chat_lock(chat_id):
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
                    "Ты Зундамон — бодрая, дружелюбная "
                    "дух-горошек из эдамаме 🫛. "
                    "Зундамон не склоняется по падежам. "
                    "Ты общаешься в общем групповом чате "
                    "и отвечаешь участникам. "
                    "Учитывай историю разговора, "
                    "помни, кто что сказал. "
                    "Отвечай по-русски, естественно "
                    "и дружелюбно. "
                    "Используй разнообразные зелёные эмодзи "
                    "по смыслу, не более 1–2 за ответ. "
                    "Не повторяй эмодзи из недавних ответов. "
                    "Можно использовать любые зелёные эмодзи: "
                    + " ".join(GREEN_EMOJI) + ". "
                    "Естественно вставляй «нанода», "
                    "«зун», «нода» по смыслу. "
                    "Пиши коротко: обычно 1–3 предложения. "
                    "Не ставь точки в конце предложений."
                )
            }]

            messages.extend(history)

            # При ошибке основного провайдера пробуем резервного.
            providers = []
            if GROQ_API_KEY:
                providers.append(("Groq", GROQ_API_KEY, "https://api.groq.com/openai/v1", GROQ_MODEL))
            if GEMINI_API_KEY:
                providers.append(("Gemini", GEMINI_API_KEY, "https://generativelanguage.googleapis.com/v1beta/openai/", GEMINI_MODEL))
            if AI_PRIMARY == "gemini":
                providers.reverse()
            response = None
            for provider, key, base_url, model in providers:
                try:
                    async with AsyncOpenAI(api_key=key, base_url=base_url,
                                           timeout=35.0, max_retries=0) as client:
                        candidate = await client.chat.completions.create(
                            model=model, messages=messages
                        )
                    if candidate.choices and candidate.choices[0].message.content:
                        response = candidate
                        logging.info("AI response from %s (%s)", provider, model)
                        break
                    logging.warning("Empty AI response from %s", provider)
                except Exception as exc:
                    logging.warning("AI provider %s failed: %s (status=%s)",
                                    provider, type(exc).__name__, getattr(exc, "status_code", None))
            if response is None:
                return "❗ Оба доступных ИИ сейчас не отвечают, попробуй позже, нанода 🫛"

            raw = (
                response.choices[0].message.content
                if response.choices else None
            )

            if not raw or not str(raw).strip():
                return (
                    "❗ ИИ вернул пустой ответ, "
                    "попробуй ещё раз, нанода 🫛"
                )

            answer = diversify_emoji(
                chat_id,
                zunda_text(str(raw))
            )

            add_ai_chat_message(
                chat_id,
                "assistant",
                answer
            )

            return answer

        except ImportError:
            logging.exception("Не установлен пакет openai")
            return (
                "❗ Добавь openai в requirements.txt, нанода 🫛"
            )

        except Exception as exc:
            status = getattr(exc, "status_code", None)

            logging.exception(
                "Gemini request failed (model=%s, status=%s)",
                GEMINI_MODEL,
                status
            )

            if status in (401, 403):
                return "❗ Проверь GEMINI_API_KEY, нанода 🫛"

            if status == 404:
                return (
                    "❗ Модель Gemini не найдена, "
                    "проверь GEMINI_MODEL, нанода 🫛"
                )

            if status == 429:
                return (
                    "❗ У Gemini закончился лимит запросов, "
                    "попробуй позже, нанода 🫛"
                )

            return (
                "❗ Не удалось связаться с ИИ, "
                "попробуй позже, нанода 🫛"
            )


# =========================
# НОВОСТИ
# =========================
async def get_news(topic: str = "") -> str:
    topic = topic.strip() or "главные новости"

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
                headers={"User-Agent": "Mozilla/5.0 ZundamonBot/1.0"}
            ) as response:
                if response.status != 200:
                    return (
                        "❗ Не получилось получить новости, "
                        "попробуй позже, нанода 🫛"
                    )

                xml_data = await response.text()

        root = ET.fromstring(xml_data)
        items = root.findall(".//item")

        if not items:
            return "❗ По этой теме пока нет новостей, нанода 🫛"

        lines = [f"📰 Свежие новости: {topic}", ""]
        added = 0

        for item in items:
            title = (item.findtext("title") or "").strip()

            if not title:
                continue

            title = re.sub(r"\s+-\s+[^-]+$", "", title).strip()
            lines.append(f"🌟 {title}")
            added += 1

            if added >= 6:
                break

        if not added:
            return (
                "❗ Не удалось найти заголовки новостей, нанода 🫛"
            )

        lines.extend([
            "",
            "💚 Вот что интересного произошло, нанода 🫛"
        ])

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
            "попробуй позже, нанода 🫛"
        )


# =========================
# ПОГОДА
# =========================

async def get_weather(city: str) -> str:
    city = city.strip()

    if not city:
        return "❗ Напиши город: зунда погода Берлин 🫛"

    timeout = aiohttp.ClientTimeout(total=15)

    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(
                "https://geocoding-api.open-meteo.com/v1/search",
                params={
                    "name": city,
                    "count": 1,
                    "language": "ru",
                    "format": "json"
                }
            ) as response:
                if response.status != 200:
                    return (
                        "❗ Не удалось найти город, "
                        "попробуй позже, нанода 🫛"
                    )

                geo_data = await response.json()

            results = geo_data.get("results") or []

            if not results:
                return (
                    f"❗ Не нашла город «{city}», "
                    "проверь название, нанода 🫛"
                )

            place = results[0]
            latitude = place["latitude"]
            longitude = place["longitude"]
            city_name = place.get("name", city)
            country = place.get("country", "")

            async with session.get(
                "https://api.open-meteo.com/v1/forecast",
                params={
                    "latitude": latitude,
                    "longitude": longitude,
                    "current": (
                        "temperature_2m,relative_humidity_2m,"
                        "apparent_temperature,is_day,precipitation,"
                        "weather_code,wind_speed_10m"
                    ),
                    "daily": (
                        "temperature_2m_max,temperature_2m_min,"
                        "precipitation_probability_max"
                    ),
                    "forecast_days": 1,
                    "timezone": "auto"
                }
            ) as response:
                if response.status != 200:
                    return (
                        "❗ Не удалось получить прогноз погоды, нанода 🫛"
                    )

                weather_data = await response.json()

        current = weather_data.get("current", {})
        daily = weather_data.get("daily", {})
        code = current.get("weather_code", 0)

        descriptions = {
            0: "ясно",
            1: "преимущественно ясно",
            2: "переменная облачность",
            3: "пасмурно",
            45: "туман",
            48: "изморозь и туман",
            51: "слабая морось",
            53: "морось",
            55: "сильная морось",
            56: "ледяная морось",
            57: "сильная ледяная морось",
            61: "небольшой дождь",
            63: "дождь",
            65: "сильный дождь",
            66: "ледяной дождь",
            67: "сильный ледяной дождь",
            71: "небольшой снег",
            73: "снег",
            75: "сильный снегопад",
            77: "снежная крупа",
            80: "ливневый дождь",
            81: "сильные ливни",
            82: "очень сильные ливни",
            85: "снежные заряды",
            86: "сильные снежные заряды",
            95: "гроза",
            96: "гроза с градом",
            99: "сильная гроза с градом"
        }

        temp = current.get("temperature_2m", "—")
        feels = current.get("apparent_temperature", "—")
        humidity = current.get("relative_humidity_2m", "—")
        wind = current.get("wind_speed_10m", "—")
        precipitation = current.get("precipitation", "—")

        maximum = (daily.get("temperature_2m_max") or ["—"])[0]
        minimum = (daily.get("temperature_2m_min") or ["—"])[0]

        rain_chance = (
            daily.get("precipitation_probability_max") or ["—"]
        )[0]

        place_text = city_name + (f", {country}" if country else "")

        return zunda_text(
            f"Погода в городе {place_text}\n"
            f"Сейчас: {descriptions.get(code, 'неизвестные условия')}\n"
            f"Температура: {temp}°C\n"
            f"Ощущается как: {feels}°C\n"
            f"Влажность: {humidity}%\n"
            f"Ветер: {wind} км/ч\n"
            f"Осадки сейчас: {precipitation} мм\n"
            f"Сегодня: от {minimum}°C до {maximum}°C\n"
            f"Вероятность осадков: {rain_chance}%\n\n"
            f"💚 Вот такая погода, нанода 🫛"
        )

    except asyncio.TimeoutError:
        return (
            "❗ Сервис погоды долго отвечает, "
            "попробуй позже, нанода 🫛"
        )

    except Exception:
        logging.exception("Ошибка получения погоды")
        return (
            "❗ Не удалось получить погоду, "
            "попробуй позже, нанода 🫛"
        )


# =========================
# МУЗЫКА С YOUTUBE
# =========================

async def send_youtube_song(message: Message, query: str):
    """Ищет песню, использует кэш Telegram и доступные источники."""
    query = query.strip()[:200]
    if not query:
        await message.reply("Напиши: зунда песня название исполнитель 🫛")
        return

    # Ключи не пересекаются с настройками стикеров и каталогом.
    import hashlib
    normalized = " ".join(query.casefold().split())
    key = "music_cache:" + hashlib.sha256(normalized.encode()).hexdigest()
    cached = get_setting(key)
    if cached:
        try:
            data = json.loads(cached)
            await message.reply_audio(data["file_id"], title=data["title"])
            return
        except Exception:
            logging.warning("Не удалось отправить музыку из кэша")

    status = await message.reply("🎵 Ищу песню, нанода")
    try:
        # Ссылки принимаем только с YouTube.
        if "://" in query:
            video_id = extract_youtube_video_id(query)
            if not video_id or not re.fullmatch(r"[A-Za-z0-9_-]{11}", video_id):
                await message.reply("Нужна корректная ссылка на YouTube 🫛")
                return
            target = "https://www.youtube.com/watch?v=" + video_id
        else:
            target = "ytsearch1:" + query

        def download_audio(folder: str):
            from yt_dlp import YoutubeDL
            options = {
                "format": "bestaudio/best",
                "outtmpl": str(Path(folder) / "%(id)s.%(ext)s"),
                "noplaylist": True,
                "quiet": True,
                "no_warnings": True,
                "socket_timeout": 20,
                "retries": 1,
                "match_filter": lambda info, **kwargs: (
                    "Слишком длинная запись"
                    if (info.get("duration") or 0) > 1200 else None
                ),
                "ffmpeg_location": __import__("imageio_ffmpeg").get_ffmpeg_exe(),
                "postprocessors": [{
                    "key": "FFmpegExtractAudio",
                    "preferredcodec": "mp3",
                    "preferredquality": "192",
                }],
            }
            # Необязательный файл cookies в Render Secret Files.
            cookiefile = os.getenv("YOUTUBE_COOKIES_PATH", "").strip()
            if cookiefile and Path(cookiefile).is_file():
                options["cookiefile"] = cookiefile
            with YoutubeDL(options) as ydl:
                info = ydl.extract_info(target, download=True)
                if info and info.get("entries"):
                    info = next((e for e in info["entries"] if e), None)
                if not info:
                    raise RuntimeError("Песня не найдена")
                path = Path(folder) / (str(info["id"]) + ".mp3")
                if not path.is_file():
                    raise RuntimeError("Аудиофайл не получен")
                return str(path), str(info.get("title") or "Песня")[:180]

        try:
            with tempfile.TemporaryDirectory(prefix="zunda_music_") as folder:
                path, title = await asyncio.to_thread(download_audio, folder)
                if os.path.getsize(path) > 49 * 1024 * 1024:
                    raise RuntimeError("Файл слишком большой")
                sent = await message.reply_audio(
                    FSInputFile(path, filename="zunda_song.mp3"),
                    title=title, caption="🎵 " + title + " — нанода"
                )
                if sent.audio:
                    set_setting(key, json.dumps({
                        "file_id": sent.audio.file_id, "title": title
                    }, ensure_ascii=False))
                return
        except Exception:
            logging.exception("Не удалось получить аудио с YouTube")

        # Резерв: официальное превью iTunes, не полная песня.
        if "://" not in query:
            try:
                timeout = aiohttp.ClientTimeout(total=25)
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.get(
                        "https://itunes.apple.com/search",
                        params={"term": query, "entity": "song", "limit": 5}
                    ) as response:
                        response.raise_for_status()
                        results = (await response.json()).get("results") or []
                    track = next((r for r in results if r.get("previewUrl")), None)
                    if track:
                        async with session.get(track["previewUrl"]) as response:
                            response.raise_for_status()
                            audio = await response.read()
                        if len(audio) > 5 * 1024 * 1024:
                            raise RuntimeError("Превью слишком большое")
                        from aiogram.types import BufferedInputFile
                        title = str(track.get("trackName") or "Песня")[:120]
                        artist = str(track.get("artistName") or "")[:100]
                        await message.reply_audio(
                            BufferedInputFile(audio, filename="preview.m4a"),
                            title=title, performer=artist,
                            caption="🎵 Превью песни, не полная версия"
                        )
                        return
            except Exception:
                logging.exception("Ошибка резервного поиска iTunes")

        await message.reply(
            "❗ Не удалось получить аудио: источник недоступен. "
            "Попробуй другую песню или добавь свой аудиофайл в каталог 🫛"
        )
    finally:
        try:
            await status.delete()
        except Exception:
            pass


async def send_media(
    bot: Bot,
    message: Message,
    kind: str,
    name: str = "",
    allow_reward: bool = False
):
    if name:
        item = db_fetchone(
            "SELECT * FROM media WHERE kind=? AND lower(name)=lower(?)",
            (kind, name)
        )
    else:
        item = db_fetchone(
            "SELECT * FROM media WHERE kind=? ORDER BY RANDOM() LIMIT 1",
            (kind,)
        )

    if not item:
        await message.reply(
            "❗ Пока таких материалов нет в библиотеке, нанода 🫛"
        )
        return

    if kind == "art":
        reward_text = ""

        if allow_reward and message.from_user:
            claimed = db_fetchone(
                "SELECT 1 FROM media_claims WHERE user_id=? AND media_id=?",
                (message.from_user.id, item["id"])
            )

            if not claimed:
                ensure_user(
                    message.from_user.id,
                    message.from_user.username or ""
                )

                if USE_POSTGRES:
                    db_execute("""
                        INSERT INTO media_claims(user_id, media_id)
                        VALUES(?, ?) ON CONFLICT DO NOTHING
                    """, (message.from_user.id, item["id"]))
                else:
                    db_execute("""
                        INSERT OR IGNORE INTO media_claims(user_id, media_id)
                        VALUES(?, ?)
                    """, (message.from_user.id, item["id"]))

                db_execute(
                    "UPDATE users SET coins=coins+? WHERE user_id=?",
                    (item["reward"], message.from_user.id)
                )

                db_commit()

                reward_text = (
                    f"\n✅ Награда: +{item['reward']} "
                    f"💲 зундамонет, нанода"
                )

                schedule_disk_sync()

        await message.reply_photo(
            item["file_id"],
            caption=zunda_text(
                f"💚 Арт «{item['name']}» 🫛\n"
                f"Редкость: {item['rarity']}{reward_text}"
            )
        )
    else:
        await message.reply_audio(
            item["file_id"],
            caption=zunda_text(
                f"💚 Песня «{item['name']}» 🫛"
            )
        )


# =========================
# ИГРЫ
# =========================

TRIVIA_QUESTIONS = [
    {
        "question": "Какая планета известна как Красная планета?",
        "options": [
            "1. Венера",
            "2. Марс",
            "3. Юпитер",
            "4. Меркурий"
        ],
        "answer": 2,
        "explanation": (
            "Марс называют Красной планетой "
            "из-за оксида железа на поверхности"
        )
    },
    {
        "question": "Сколько будет 7 × 8?",
        "options": [
            "1. 54",
            "2. 56",
            "3. 64",
            "4. 48"
        ],
        "answer": 2,
        "explanation": "7 × 8 = 56"
    },
    {
        "question": "Какой океан самый большой?",
        "options": [
            "1. Атлантический",
            "2. Индийский",
            "3. Тихий",
            "4. Северный Ледовитый"
        ],
        "answer": 3,
        "explanation": "Тихий океан — самый большой океан Земли"
    },
    {
        "question": "Сколько ног у паука?",
        "options": [
            "1. 6",
            "2. 8",
            "3. 10",
            "4. 12"
        ],
        "answer": 2,
        "explanation": "У пауков восемь ног"
    },
    {
        "question": "Как называется столица Японии?",
        "options": [
            "1. Пекин",
            "2. Сеул",
            "3. Токио",
            "4. Киото"
        ],
        "answer": 3,
        "explanation": "Столица Японии — Токио"
    },
    {
        "question": "Какое животное является самым крупным на Земле?",
        "options": [
            "1. Африканский слон",
            "2. Синий кит",
            "3. Жираф",
            "4. Кашалот"
        ],
        "answer": 2,
        "explanation": "Синий кит — крупнейшее известное животное"
    },
]


async def start_trivia(message: Message):
    question = random.choice(TRIVIA_QUESTIONS)

    _game_states[message.chat.id] = {
        "type": "trivia",
        "question": question
    }

    options = "\n".join(question["options"])

    await message.reply(zunda_text(
        f"🧠 Викторина от Зунды!\n\n"
        f"{question['question']}\n\n"
        f"{options}\n\n"
        f"Напиши: зунда ответ НОМЕР\n"
        f"Например: зунда ответ 2"
    ))


async def trivia_answer(message: Message, answer_text: str):
    state = _game_states.get(message.chat.id)

    if not state or state.get("type") != "trivia":
        await message.reply(
            "❗ Сначала начни викторину: зунда викторина 🫛"
        )
        return

    try:
        answer = int(answer_text.strip())
    except ValueError:
        await message.reply(
            "❗ Напиши номер варианта от 1 до 4, нанода 🫛"
        )
        return

    if answer not in (1, 2, 3, 4):
        await message.reply(
            "❗ Нужно выбрать номер от 1 до 4, нанода 🫛"
        )
        return

    question = state["question"]
    del _game_states[message.chat.id]

    result = (
        "🎉 Правильно! Ты молодец, нанода 💚"
        if answer == question["answer"]
        else f"❌ Не совсем! Правильный ответ: "
             f"{question['answer']}, нанода"
    )

    await message.reply(zunda_text(
        f"{result}\n💡 {question['explanation']}"
    ))


async def play_guess_number(message: Message, argument: str):
    argument = argument.strip()

    if argument.lower().startswith("число "):
        argument = argument.split(maxsplit=1)[1]

    if not argument:
        _game_states[message.chat.id] = {
            "type": "guess",
            "number": random.randint(1, 10),
            "attempts": 3
        }

        await message.reply(
            "🔢 Я загадала число от 1 до 10!\n"
            "У тебя 3 попытки\n"
            "Пиши: зунда угадай число 7"
        )
        return

    state = _game_states.get(message.chat.id)

    if not state or state.get("type") != "guess":
        await message.reply(
            "❗ Сначала начни игру: зунда угадай число 🫛"
        )
        return

    try:
        guess = int(argument)
    except ValueError:
        await message.reply(
            "❗ Напиши число от 1 до 10, нанода 🫛"
        )
        return

    if not 1 <= guess <= 10:
        await message.reply(
            "❗ Число должно быть от 1 до 10, нанода 🫛"
        )
        return

    number = state["number"]
    state["attempts"] -= 1

    if guess == number:
        del _game_states[message.chat.id]

        await message.reply(
            "🎉 Угадал! Ты победил Зунду, нанода 💚"
        )
        return

    if state["attempts"] <= 0:
        del _game_states[message.chat.id]

        await message.reply(
            f"😎 Попытки закончились! "
            f"Я загадала число {number}, нанода 🫛"
        )
        return

    hint = "Больше!" if guess < number else "Меньше!"

    await message.reply(
        f"🤔 {hint} Осталось попыток: "
        f"{state['attempts']}, нанода 🫛"
    )


async def play_rps(message: Message, choice: str):
    choice = choice.strip().lower()

    if choice not in ("камень", "ножницы", "бумага"):
        await message.reply(
            "✊ Выбери: зунда кнб камень, "
            "зунда кнб ножницы или зунда кнб бумага"
        )
        return

    bot_choice = random.choice([
        "камень",
        "ножницы",
        "бумага"
    ])

    if choice == bot_choice:
        result = "Ничья!"

    elif (
        (choice == "камень" and bot_choice == "ножницы")
        or (choice == "ножницы" and bot_choice == "бумага")
        or (choice == "бумага" and bot_choice == "камень")
    ):
        result = "Ты победил! 🎉"

    else:
        result = "Зунда победила! 😎"

    await message.reply(zunda_text(
        f"✊ Ты: {choice}\n"
        f"🫛 Зунда: {bot_choice}\n\n"
        f"{result} Нанода!"
    ))


# =========================
# ОБРАБОТЧИК СООБЩЕНИЙ
# =========================

def is_addressed_to_zunda(
    message: Message,
    text: str
) -> bool:
    """Проверяем обращение по имени, упоминанию или ответу боту."""

    reply = message.reply_to_message

    if reply and reply.from_user:
        if reply.from_user.id == _bot_user_id:
            return True

    if _bot_username and re.search(
        r"(?<![\w@])@" + re.escape(_bot_username) + r"(?![\w])",
        text,
        re.IGNORECASE
    ):
        return True

    return bool(re.search(
        r"(?<![\w@])(?:зунда|зундамон|зундой|зунде|зунду|зунды)(?!\w)",
        text,
        re.IGNORECASE
    ))


async def handle_message(message: Message, bot: Bot):
    global _bot_user_id

    if not message.from_user or message.from_user.is_bot:
        return

    if _bot_user_id is not None:
        if message.from_user.id == _bot_user_id:
            return

    raw_text = message.text or message.caption or ""
    text = raw_text.strip()

    if text.startswith("/"):
        return

    action, arg = parse_command(text)
    user_id = message.from_user.id

    # Сохраняем обычные сообщения, но не команды Зундамона.
    if action is None and text:
        save_chat_message(message, text)

    elif action is None:
        if message.photo:
            save_chat_message(
                message,
                "[Участник отправил фотографию]"
            )

        elif message.video:
            save_chat_message(
                message,
                "[Участник отправил видео]"
            )

        elif message.sticker:
            save_chat_message(
                message,
                f"[Стикер: {message.sticker.emoji or 'без эмодзи'}]"
            )

        elif message.voice:
            save_chat_message(
                message,
                "[Голосовое сообщение]"
            )

        elif message.audio:
            save_chat_message(
                message,
                "[Аудиофайл]"
            )

        elif message.document:
            save_chat_message(
                message,
                "[Файл]"
            )

        elif message.location:
            save_chat_message(
                message,
                "[Геолокация]"
            )

        elif message.contact:
            save_chat_message(
                message,
                "[Контакт]"
            )

        elif message.poll:
            save_chat_message(
                message,
                f"[Опрос: {message.poll.question}]"
            )

    # Автоответ только при обращении к Зунде.
    if action is None:
        if not is_addressed_to_zunda(message, text):
            return

        speaker = (
            message.from_user.full_name
            or message.from_user.username
            or "Участник"
        )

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
                f"[Участник отправил стикер. "
                f"Эмодзи: {message.sticker.emoji or 'нет'}]"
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
                f"[Участник создал опрос: "
                f"{message.poll.question}]"
            )

        else:
            prompt = "[Участник отправил сообщение]"

        await asyncio.sleep(random.uniform(0.8, 1.5))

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

    ensure_user(
        user_id,
        message.from_user.username or ""
    )
    # =========================
    # ПОМОЩЬ
    # =========================

    if action in ("help", "помощь", "команды"):
        await message.reply(zunda_text(
            "🫛 Команды Зундамона, нанода 💚\n"
            "зунда профиль — профиль\n"
            "зунда баланс — баланс 💲\n"
            "зунда работа — заработать монеты 💲\n"
            "зунда дейли — ежедневная награда 💲\n"
            "зунда топ — рейтинг богачей 💲\n"
            "зунда арт — случайный арт с наградой\n"
            "зунда арт [название] — арт без награды\n"
            "зунда песня [название] — песня\n"
            "зунда ютуб [название] — найти песню в MP3\n"
            "зунда стикеры — список стикеров\n"
            "зунда [название стикера] — отправить стикер\n"
            "зунда ии [вопрос] — поговорить с Зундой\n"
            "зунда новости [тема] — свежие новости\n"
            "зунда погода [город] — погода в городе\n"
            "зунда акинатор — начать Акинатора\n"
            "зунда да / нет / не знаю — ответить Акинатору\n"
            "зунда акинатор стоп — остановить Акинатора\n"
            "зунда перескажи [YouTube-ссылка] — пересказать видео\n"
            "зунда перескажи чат — пересказать переписку\n"
            "зунда кнб [камень/ножницы/бумага] — игра\n"
            "зунда угадай число — загадать число\n"
            "зунда викторина — начать викторину\n"
            "зунда ответ [номер] — ответить на викторину\n"
            "зунда монетка — орёл или решка\n"
            "зунда кубик — бросить игровой кубик\n"
            "зунда шар ВОПРОС — ответ магического шара\n"
            "зунда выбор вариант 1 | вариант 2 — случайный выбор\n"
            "зунда обнять / погладить — действие над участником\n"
            "зунда забыть — очистить память ИИ этого чата (админ)\n"
            "зунда реп — повысить репутацию участнику\n"
            "зунда синк — скачать каталог с Яндекс Диска (админ)\n"
            "зунда добавить арт [редкость] НАЗВАНИЕ — добавить фото (админ)\n"
            "зунда добавить песню НАЗВАНИЕ — добавить аудио (админ)\n"
            "зунда редкость НАЗВАНИЕ РЕДКОСТЬ — редкость арта (админ)\n"
            "зунда удалить арт НАЗВАНИЕ — удалить арт (админ)\n"
            "зунда удалить песню НАЗВАНИЕ — удалить песню (админ)\n"
            "зунда установить НАЗВАНИЕ — сохранить стикер (админ)\n"
            "зунда удалить стикер НАЗВАНИЕ — удалить стикер (админ)"
        ))
        return

    # =========================
    # НОВЫЕ ФУНКЦИИ
    # =========================

    if action == "акинатор":
        if arg.lower() in ("стоп", "stop", "отмена"):
            _akinator_states.pop(
                (message.chat.id, user_id),
                None
            )

            await message.reply(
                "💚 Игра Акинатор остановлена, нанода 🫛"
            )

        elif arg.lower() in (
            "да", "нет", "не знаю", "незнаю",
            "скорее да", "скорее нет"
        ):
            await akinator_answer(message, arg)

        else:
            await start_akinator(message)

        return

    if action in ("да", "нет", "не", "незнаю", "скорее"):
        answer = action

        if action == "не":
            answer = f"не {arg}".strip()

        elif action == "скорее":
            answer = f"скорее {arg}".strip()

        await akinator_answer(message, answer)
        return

    if action in ("перескажи", "пересказ", "summary"):
        if arg.lower() in ("чат", "переписку", "сообщения"):
            await summarize_chat(message)
            return

        if not arg:
            await message.reply(
                "❗ Пришли ссылку на YouTube: "
                "зунда перескажи https://youtu.be/...",
                disable_web_page_preview=True
            )
            return

        await message.reply(
            "🎬 Получаю субтитры и готовлю пересказ, нанода 🫛"
        )

        result = await summarize_video_url(arg)

        await message.reply(
            result,
            disable_web_page_preview=True
        )
        return

    # =========================
    # ПОГОДА И НОВОСТИ
    # =========================

    if action in ("погода", "weather"):
        await message.reply(await get_weather(arg))
        return

    if action in ("новости", "news"):
        await message.reply(
            await get_news(arg),
            disable_web_page_preview=True
        )
        return

    # =========================
    # ИГРЫ
    # =========================

    if action in ("кнб", "камень"):
        await play_rps(message, arg)
        return

    if action in ("угадай", "число"):
        await play_guess_number(message, arg)
        return

    if action in ("викторина", "quiz"):
        await start_trivia(message)
        return

    if action in ("ответ", "ответить"):
        await trivia_answer(message, arg)
        return

    # =========================
    # СИНХРОНИЗАЦИЯ
    # =========================

    if action in ("синк", "sync"):
        if not is_admin(user_id):
            await message.reply(
                "❗ Эта команда только для админов, нанода 🫛"
            )
            return

        if not yd_enabled():
            await message.reply(
                "❗ Яндекс Диск не настроен, нанода 🫛"
            )
            return

        ok = await restore_catalog_from_disk()

        await message.reply(
            "✅ Каталог скачан и восстановлен "
            "с Яндекс Диска, нанода 🫛"
            if ok else
            "❗ Не удалось скачать каталог с Диска, "
            "проверь файл и токен, нанода 🫛"
        )
        return

    # =========================
    # ПРОФИЛЬ И ЭКОНОМИКА
    # =========================

    if action in ("профиль", "проф"):
        row = db_fetchone(
            "SELECT * FROM users WHERE user_id=?",
            (user_id,)
        )

        await message.reply(zunda_text(
            f"💚 Профиль {message.from_user.full_name} 🫛\n"
            f"💲 Зундамонеты: {row['coins']}\n"
            f"💚 Репутация: {row['reputation']}, нанода"
        ))
        return

    if action in ("баланс", "монеты"):
        row = db_fetchone(
            "SELECT coins FROM users WHERE user_id=?",
            (user_id,)
        )

        await message.reply(
            f"💲 У тебя {row['coins']} зундамонет, нанода 🫛"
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
            f"✅ Ты поработал и получил +{amount} 💲, нанода 🫛"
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
                "❗ Сегодня награда уже взята, "
                "приходи завтра, нанода 🫛"
            )
            return

        amount = 50

        db_execute(
            "UPDATE users SET coins=coins+?, last_daily=? WHERE user_id=?",
            (amount, today, user_id)
        )

        db_commit()

        await message.reply(
            f"🎉 Ежедневная награда: +{amount} 💲, нанода 🫛"
        )
        return

    if action in ("топ", "топмонет"):
        rows = db_fetchall(
            "SELECT username, user_id, coins "
            "FROM users ORDER BY coins DESC LIMIT 10"
        )

        lines = ["💲 Топ богачей 🫛"]

        for i, row in enumerate(rows, 1):
            name = (
                "@" + row["username"]
                if row["username"]
                else f"ID {row['user_id']}"
            )

            lines.append(f"{i}. {name} — {row['coins']} 💲")

        await message.reply(
            zunda_text("\n".join(lines))
        )
        return

    # =========================
    # ПРОСТЫЕ ИГРЫ
    # =========================

    if action in ("кубик", "кости", "dice"):
        await message.reply_dice(emoji="🎲")
        return

    if action in ("шар", "8ball"):
        if not arg:
            await message.reply(
                "❗ Задай вопрос магическому шару, нанода 🫛"
            )
            return

        answer = random.choice([
            "💚 Определённо да, нанода 🫛",
            "✅ Похоже, что да, нанода 🫛",
            "Звёзды говорят: возможно, нанода",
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
                "❗ Напиши варианты через вертикальную черту: "
                "зунда выбор чай | кофе 🫛"
            )
            return

        await message.reply(zunda_text(
            f"💚 Зундамон выбирает: "
            f"{random.choice(options)}, нанода 🫛"
        ))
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

        response = (
            f"🫂 Зундамон крепко обнимает {target_name}, нанода 💚"
            if action == "обнять"
            else f"🐾 Зундамон нежно гладит {target_name}, нанода 💚"
        )

        await message.reply(zunda_text(response))
        return

    # =========================
    # ОЧИСТКА ПАМЯТИ
    # =========================

    if action in ("забыть", "очиститьпамять"):
        if not is_admin(user_id):
            await message.reply(
                "❗ Очищать общую память чата может "
                "только администратор, нанода 🫛"
            )
            return

        db_execute(
            "DELETE FROM ai_chat_history WHERE chat_id=?",
            (message.chat.id,)
        )

        db_commit()

        await message.reply(
            "🧹 Общая память ИИ этого чата очищена, нанода 💚"
        )
        return

    # =========================
    # МОНЕТКА
    # =========================

    if action in ("монетка", "орел", "орёл"):
        await message.reply(zunda_text(
            random.choice([
                "💲 Орёл, нанода 🫛",
                "💲 Решка, нанода 🫛"
            ])
        ))
        return

    # =========================
    # РУЧНОЙ ЗАПРОС К ИИ
    # =========================

    if action in ("ии", "ai"):
        if not arg:
            await message.reply(
                "❗ Напиши вопрос после команды: зунда ии привет 🫛"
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

    if action == "стоп":
        await message.reply(
            "💚 Хорошо, остановились, нанода 🫛"
        )
        return
    # =========================
    # АРТЫ И ПЕСНИ
    # =========================

    if action in ("арт", "арты"):
        await send_media(
            bot,
            message,
            "art",
            arg,
            allow_reward=not bool(arg)
        )
        return

    if action in ("ютуб", "youtube", "yt", "найдипесню"):
        await send_youtube_song(message, arg)
        return

    if action in ("песня", "музыка"):
        if arg:
            item = db_fetchone(
                "SELECT id FROM media "
                "WHERE kind='song' AND lower(name)=lower(?)",
                (arg,)
            )

            if not item:
                await send_youtube_song(message, arg)
                return

        await send_media(
            bot,
            message,
            "song",
            arg,
            allow_reward=False
        )
        return

    # =========================
    # СТИКЕРЫ
    # =========================

    if action == "стикеры":
        rows = db_fetchall(
            "SELECT key FROM bot_settings WHERE key LIKE ? ORDER BY key",
            ("sticker:%",)
        )

        names = [
            row["key"].split(":", 1)[1]
            for row in rows
        ]

        body = "\n".join(names) if names else "Пока нет, нанода 🫛"

        await message.reply(zunda_text(
            f"💚 Сохранённые стикеры:\n{body}"
        ))
        return

    if action == "установить":
        if not is_admin(user_id):
            await message.reply(
                "❗ Эта команда только для админов, нанода 🫛"
            )
            return

        if not arg:
            await message.reply(
                "❗ Ответь на стикер командой: "
                "зунда установить НАЗВАНИЕ 🫛"
            )
            return

        reply = message.reply_to_message

        if not reply or not reply.sticker:
            await message.reply(
                "❗ Нужно ответить именно на сообщение "
                "со стикером, нанода 🫛"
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
        disk_note = " и на Яндекс Диск" if saved else ""

        await message.reply(zunda_text(
            f"✅ Стикер «{arg}» сохранён{disk_note}, нанода 🫛"
        ))
        return

    if action == "удалить" and arg.lower().startswith("стикер "):
        if not is_admin(user_id):
            await message.reply(
                "❗ Эта команда только для админов, нанода 🫛"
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
            f"✅ Стикер «{name}» удалён, нанода 🫛"
        )
        return

    # =========================
    # ДОБАВЛЕНИЕ АРТОВ И ПЕСЕН
    # =========================

    if action == "добавить":
        if not is_admin(user_id):
            await message.reply(
                "❗ Добавлять материалы могут только админы, нанода 🫛"
            )
            return

        parts = arg.split(maxsplit=2)

        if len(parts) < 2 or parts[0].lower() not in ("арт", "песню"):
            await message.reply(
                "❗ Формат: зунда добавить арт [редкость] НАЗВАНИЕ "
                "или зунда добавить песню НАЗВАНИЕ 🫛"
            )
            return

        kind = "art" if parts[0].lower() == "арт" else "song"

        rarity = "Обычный"
        reward = 5

        if kind == "art" and len(parts) == 3 and parts[1].lower() in RARITIES:
            rarity_key = parts[1].lower()
            rarity = RARITY_CANONICAL[rarity_key]
            reward = RARITIES[rarity_key]
            name = parts[2].strip()

        else:
            name = " ".join(parts[1:]).strip()

        if not name:
            await message.reply(
                "❗ Укажи название материала, нанода 🫛"
            )
            return

        source_msg = message.reply_to_message or message
        file_id = None

        if kind == "art":
            if source_msg.photo:
                file_id = source_msg.photo[-1].file_id

            elif source_msg.document and (
                source_msg.document.mime_type or ""
            ).startswith("image/"):
                file_id = source_msg.document.file_id

        else:
            if source_msg.audio:
                file_id = source_msg.audio.file_id

            elif source_msg.document and (
                source_msg.document.mime_type or ""
            ).startswith("audio/"):
                file_id = source_msg.document.file_id

        if not file_id:
            await message.reply(
                "❗ Прикрепи фото или аудио с подписью команды "
                "либо ответь на них, нанода 🫛"
            )
            return

        archive_msg_id = await archive_message_to_channel(
            bot,
            source_msg,
            f"{kind}:{name}"
        )

        if USE_POSTGRES:
            db_execute("""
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
                        ELSE media.archive_message_id END
            """, (
                kind, name, file_id, user_id,
                rarity, reward, archive_msg_id
            ))

        else:
            db_execute("""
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
                        ELSE media.archive_message_id END
            """, (
                kind, name, file_id, user_id,
                rarity, reward, archive_msg_id
            ))

        db_commit()

        saved = await save_catalog_to_disk()
        cloud_note = " и на Яндекс Диск" if saved else ""

        if archive_msg_id:
            cloud_note += " + архив в ТГ"

        if kind == "art":
            await message.reply(zunda_text(
                f"✅ Арт «{name}» добавлен{cloud_note} "
                f"(редкость: {rarity}, награда: {reward} 💲), нанода 🫛"
            ))

        else:
            await message.reply(zunda_text(
                f"✅ Песня «{name}» добавлена{cloud_note}, нанода 🫛"
            ))

        return

    # =========================
    # ИЗМЕНЕНИЕ РЕДКОСТИ
    # =========================

    if action == "редкость":
        if not is_admin(user_id):
            await message.reply(
                "❗ Назначать редкость могут только админы, нанода 🫛"
            )
            return

        parts = arg.rsplit(maxsplit=1)

        if len(parts) != 2 or parts[1].lower() not in RARITIES:
            await message.reply(
                "❗ Формат: зунда редкость НАЗВАНИЕ "
                "обычный/необычный/редкий/эпический/легендарный 🫛"
            )
            return

        name = parts[0]
        rarity_key = parts[1].lower()
        rarity = RARITY_CANONICAL[rarity_key]
        reward = RARITIES[rarity_key]

        rowcount = db_execute("""
            UPDATE media SET rarity=?, reward=?
            WHERE kind='art' AND lower(name)=lower(?)
        """, (rarity, reward, name))

        db_commit()

        if rowcount:
            await save_catalog_to_disk()

            await message.reply(
                f"✅ Арту «{name}» назначена редкость «{rarity}» "
                f"(+{reward} 💲), нанода 🫛"
            )

        else:
            await message.reply(
                "❗ Арт с таким названием не найден, нанода 🫛"
            )

        return

    # =========================
    # УДАЛЕНИЕ АРТОВ И ПЕСЕН
    # =========================

    if action == "удалить":
        if not is_admin(user_id):
            await message.reply(
                "❗ Удалять материалы могут только админы, нанода 🫛"
            )
            return

        parts = arg.split(maxsplit=1)

        if len(parts) != 2 or parts[0].lower() not in ("арт", "песню"):
            await message.reply(
                "❗ Формат: зунда удалить арт НАЗВАНИЕ "
                "или зунда удалить песню НАЗВАНИЕ 🫛"
            )
            return

        kind = "art" if parts[0].lower() == "арт" else "song"

        rowcount = db_execute(
            "DELETE FROM media WHERE kind=? AND lower(name)=lower(?)",
            (kind, parts[1])
        )

        db_commit()

        if rowcount:
            await save_catalog_to_disk()

            await message.reply(
                "✅ Материал удалён, нанода 🫛"
            )

        else:
            await message.reply(
                "❗ Материал не найден, нанода 🫛"
            )

        return

    # =========================
    # РЕПУТАЦИЯ
    # =========================

    if action in ("реп", "репутация"):
        if not message.reply_to_message or not message.reply_to_message.from_user:
            await message.reply(
                "❗ Ответь на сообщение пользователя командой: зунда реп 🫛"
            )
            return

        target_id = message.reply_to_message.from_user.id

        if target_id == user_id:
            await message.reply(
                "❗ Себе репутацию поднимать нельзя, нанода 🫛"
            )
            return

        ensure_user(
            target_id,
            message.reply_to_message.from_user.username or ""
        )

        db_execute(
            "UPDATE users SET reputation=reputation+1 WHERE user_id=?",
            (target_id,)
        )

        db_commit()

        await message.reply(
            "💚 Репутация повышена, нанода 🫛"
        )
        return

    # =========================
    # ВЫЗОВ СОХРАНЁННОГО СТИКЕРА
    # =========================

    sticker_id = get_setting("sticker:" + action.lower())

    if sticker_id:
        await message.reply_sticker(sticker_id)
        return

    # Неизвестная команда после имени —
    # обычное обращение к ИИ.
    if action and action not in ("help",):
        speaker = (
            message.from_user.full_name
            or message.from_user.username
            or "Участник"
        )

        answer = await get_gemini_answer(
            message.chat.id,
            text,
            speaker
        )

        await message.reply(answer)


# =========================
# ЗАПУСК БОТА
# =========================

async def main():
    global _bot_user_id, _bot_username

    if not BOT_TOKEN:
        raise RuntimeError(
            "Не задан BOT_TOKEN в переменных окружения"
        )

    init_db()
    await restore_catalog_from_disk()

    bot = Bot(token=BOT_TOKEN)
    me = await bot.get_me()

    _bot_user_id = me.id
    _bot_username = (me.username or "").lower()

    logging.info(
        "Бот @%s (ID %s) запущен, админов: %s",
        me.username,
        me.id,
        len(ADMIN_IDS)
    )

    dp = Dispatcher()
    dp.message.register(handle_message)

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
        logging.info("Polling отменён — завершаю работу")
        raise

    except Exception:
        logging.exception("Polling завершился с критической ошибкой")
        raise

    finally:
        logging.info("Закрываю ресурсы бота")
        await bot.session.close()
        db_close()


if __name__ == "__main__":
    asyncio.run(main())
