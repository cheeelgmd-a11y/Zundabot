import asyncio
import io
import json
import logging
import os
import random
import sqlite3
from datetime import date
from typing import Any

from aiogram import Bot, Dispatcher, F
from aiogram.types import BufferedInputFile, Message

logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
DATABASE = os.getenv("DATABASE_PATH", "zundamon.db")

STORAGE_CHANNEL_RAW = os.getenv("STORAGE_CHANNEL_ID", "").strip()
STORAGE_CHANNEL_ID: int | None = None
if STORAGE_CHANNEL_RAW:
    try:
        STORAGE_CHANNEL_ID = int(STORAGE_CHANNEL_RAW)
    except ValueError:
        logging.warning("Некорректный STORAGE_CHANNEL_ID: %s", STORAGE_CHANNEL_RAW)

CATALOG_FILENAME = "zundamon_catalog.json"
CATALOG_CAPTION_PREFIX = "ZUNDAMON_CATALOG_V1"

# Несколько администраторов: ADMIN_IDS=123456789,987654321
# Для совместимости также поддерживается старый ADMIN_ID.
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

conn = sqlite3.connect(DATABASE)
conn.row_factory = sqlite3.Row
db = conn.cursor()

# Синхронизация облачного каталога с сериализацией обновлений
_catalog_lock = asyncio.Lock()
_bot_ref: Bot | None = None


def init_db():
    db.executescript("""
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
    """)
    columns = {row["name"] for row in db.execute("PRAGMA table_info(media)").fetchall()}
    if "rarity" not in columns:
        db.execute("ALTER TABLE media ADD COLUMN rarity TEXT DEFAULT 'Обычный'")
    if "reward" not in columns:
        db.execute("ALTER TABLE media ADD COLUMN reward INTEGER DEFAULT 5")
    if "archive_message_id" not in columns:
        db.execute("ALTER TABLE media ADD COLUMN archive_message_id INTEGER DEFAULT 0")
    conn.commit()


def ensure_user(user_id: int, username: str = ""):
    db.execute(
        "INSERT OR IGNORE INTO users(user_id, username) VALUES(?, ?)",
        (user_id, username or ""),
    )
    if username:
        db.execute("UPDATE users SET username=? WHERE user_id=?", (username, user_id))
    conn.commit()


def get_setting(key: str):
    row = db.execute("SELECT value FROM bot_settings WHERE key=?", (key,)).fetchone()
    return row["value"] if row else None


def set_setting(key: str, value: str):
    db.execute(
        "INSERT INTO bot_settings(key,value) VALUES(?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, value),
    )
    conn.commit()


def build_catalog_payload() -> dict[str, Any]:
    media_rows = db.execute(
        "SELECT id, kind, name, file_id, owner_id, rarity, reward, archive_message_id "
        "FROM media ORDER BY id"
    ).fetchall()

    claim_rows = db.execute(
        "SELECT mc.user_id, m.kind, m.name "
        "FROM media_claims mc JOIN media m ON m.id = mc.media_id"
    ).fetchall()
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
            "reward": int(row["reward"] if row["reward"] is not None else 5),
            "archive_message_id": int(row["archive_message_id"] or 0),
            "claimed_by": sorted(set(claims_map.get(key, []))),
        })

    sticker_rows = db.execute(
        "SELECT key, value FROM bot_settings WHERE key LIKE 'sticker:%' ORDER BY key"
    ).fetchall()
    stickers = {
        row["key"].split(":", 1)[1]: row["value"]
        for row in sticker_rows
    }

    return {
        "version": 1,
        "media": media_items,
        "stickers": stickers,
    }


def apply_catalog_payload(payload: dict[str, Any]):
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
        reward = int(item.get("reward") if item.get("reward") is not None else 5)
        archive_msg_id = int(item.get("archive_message_id") or 0)

        db.execute(
            "INSERT INTO media(kind, name, file_id, owner_id, rarity, reward, archive_message_id) "
            "VALUES(?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(kind, name) DO UPDATE SET "
            "file_id=excluded.file_id, "
            "owner_id=CASE WHEN excluded.owner_id != 0 THEN excluded.owner_id ELSE media.owner_id END, "
            "rarity=excluded.rarity, "
            "reward=excluded.reward, "
            "archive_message_id=CASE WHEN excluded.archive_message_id != 0 THEN excluded.archive_message_id ELSE media.archive_message_id END",
            (kind, name, file_id, owner_id, rarity, reward, archive_msg_id),
        )
        media_row = db.execute(
            "SELECT id FROM media WHERE kind=? AND lower(name)=lower(?)",
            (kind, name),
        ).fetchone()
        if media_row:
            for uid in item.get("claimed_by") or []:
                try:
                    uid_int = int(uid)
                except (TypeError, ValueError):
                    continue
                db.execute(
                    "INSERT OR IGNORE INTO users(user_id, username) VALUES(?, '')",
                    (uid_int,),
                )
                db.execute(
                    "INSERT OR IGNORE INTO media_claims(user_id, media_id) VALUES(?, ?)",
                    (uid_int, media_row["id"]),
                )

    for s_name, s_file_id in stickers.items():
        if s_name and s_file_id:
            db.execute(
                "INSERT INTO bot_settings(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                ("sticker:" + str(s_name).lower(), str(s_file_id)),
            )

    conn.commit()


async def archive_message_to_channel(bot: Bot, source_message: Message, tag: str) -> int:
    if not STORAGE_CHANNEL_ID:
        return 0
    try:
        copied = await bot.copy_message(
            chat_id=STORAGE_CHANNEL_ID,
            from_chat_id=source_message.chat.id,
            message_id=source_message.message_id,
        )
        await bot.send_message(
            chat_id=STORAGE_CHANNEL_ID,
            text=f"📦 Архив: {tag}",
            reply_to_message_id=copied.message_id,
        )
        return int(copied.message_id)
    except Exception:
        logging.exception("Не удалось скопировать материал в STORAGE_CHANNEL_ID")
        return 0


async def save_catalog_to_channel(bot: Bot):
    if not STORAGE_CHANNEL_ID:
        return
    async with _catalog_lock:
        try:
            payload = build_catalog_payload()
            raw_bytes = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
            doc = BufferedInputFile(raw_bytes, filename=CATALOG_FILENAME)
            sent = await bot.send_document(
                chat_id=STORAGE_CHANNEL_ID,
                document=doc,
                caption=f"{CATALOG_CAPTION_PREFIX} | items={len(payload['media'])} | stickers={len(payload['stickers'])}",
            )
            await bot.pin_chat_message(
                chat_id=STORAGE_CHANNEL_ID,
                message_id=sent.message_id,
                disable_notification=True,
            )
        except Exception:
            logging.exception("Не удалось сохранить и закрепить %s в канале", CATALOG_FILENAME)


async def restore_catalog_from_channel(bot: Bot):
    if not STORAGE_CHANNEL_ID:
        logging.info("STORAGE_CHANNEL_ID не задан — облачное восстановление отключено.")
        return
    async with _catalog_lock:
        try:
            chat = await bot.get_chat(STORAGE_CHANNEL_ID)
            pinned = getattr(chat, "pinned_message", None)
            if not pinned or not pinned.document:
                logging.info("В канале хранилища нет закреплённого каталога %s.", CATALOG_FILENAME)
                return
            if pinned.document.file_name and pinned.document.file_name != CATALOG_FILENAME:
                logging.warning("Закреплённый документ имеет имя %s, пропускаю.", pinned.document.file_name)
                return
            buf = io.BytesIO()
            await bot.download(pinned.document, destination=buf)
            buf.seek(0)
            payload = json.loads(buf.read().decode("utf-8"))
            if not isinstance(payload, dict):
                return
            apply_catalog_payload(payload)
            logging.info(
                "Каталог восстановлен из канала: артов/песен=%s, стикеров=%s",
                len(payload.get("media") or []),
                len(payload.get("stickers") or {}),
            )
        except Exception:
            logging.exception("Не удалось восстановить каталог из STORAGE_CHANNEL_ID")


def schedule_catalog_sync(bot: Bot):
    asyncio.create_task(save_catalog_to_channel(bot))


def parse_command(text: str):
    parts = (text or "").strip().split(maxsplit=2)
    if not parts or parts[0].lower() != "зунда":
        return None, ""
    if len(parts) == 1:
        return "help", ""
    action = parts[1].lower()
    argument = parts[2].strip() if len(parts) > 2 else ""
    return action, argument


async def get_gemini_answer(prompt: str) -> str:
    if not GEMINI_API_KEY:
        return "ИИ пока не настроен. Администратор должен добавить GEMINI_API_KEY в Render."
    try:
        from openai import AsyncOpenAI
        client = AsyncOpenAI(
            api_key=GEMINI_API_KEY,
            base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
        )
        response = await client.chat.completions.create(
            model=GEMINI_MODEL,
            messages=[
                {"role": "system", "content": "Ты дружелюбный помощник по имени Зундамон. Отвечай по-русски."},
                {"role": "user", "content": prompt},
            ],
        )
        return response.choices[0].message.content or "Не получилось придумать ответ."
    except Exception:
        logging.exception("Gemini request failed")
        return "Не удалось связаться с ИИ. Попробуй позже."


async def send_media(bot: Bot, message: Message, kind: str, name: str = ""):
    if name:
        item = db.execute(
            "SELECT * FROM media WHERE kind=? AND lower(name)=lower(?)",
            (kind, name),
        ).fetchone()
    else:
        item = db.execute(
            "SELECT * FROM media WHERE kind=? ORDER BY RANDOM() LIMIT 1",
            (kind,),
        ).fetchone()
    if not item:
        await message.answer("Пока таких материалов нет в библиотеке.")
        return
    if kind == "art":
        claimed = db.execute(
            "SELECT 1 FROM media_claims WHERE user_id=? AND media_id=?",
            (message.from_user.id, item["id"]),
        ).fetchone()
        reward_text = ""
        if not claimed:
            ensure_user(message.from_user.id, message.from_user.username or "")
            db.execute(
                "INSERT OR IGNORE INTO media_claims(user_id,media_id) VALUES(?,?)",
                (message.from_user.id, item["id"]),
            )
            db.execute(
                "UPDATE users SET coins=coins+? WHERE user_id=?",
                (item["reward"], message.from_user.id),
            )
            conn.commit()
            reward_text = f"\n🎁 Награда: +{item['reward']} зундамонет"
            schedule_catalog_sync(bot)
        caption = f"🎨 {item['name']}\nРедкость: {item['rarity']}{reward_text}"
        await message.answer_photo(item["file_id"], caption=caption)
    else:
        await message.answer_audio(item["file_id"], caption=f"🎵 {item['name']}")


async def handle_message(message: Message, bot: Bot):
    if not message.from_user:
        return
    text = message.text or message.caption or ""
    action, arg = parse_command(text)
    if action is None:
        return

    user_id = message.from_user.id
    ensure_user(user_id, message.from_user.username or "")

    if action in ("help", "помощь", "команды"):
        await message.answer(
            "🐾 Команды Зундамона:\n"
            "зунда профиль — профиль\n"
            "зунда баланс — баланс\n"
            "зунда работа — заработать монеты\n"
            "зунда дейли — ежедневная награда\n"
            "зунда топ — рейтинг богачей\n"
            "зунда арт [название] — получить арт\n"
            "зунда песня [название] — получить песню\n"
            "зунда стикеры — список стикеров\n"
            "зунда [название стикера] — отправить стикер\n"
            "зунда ии [вопрос] — поговорить с ИИ\n"
            "зунда монетка — орёл или решка\n"
            "зунда реп [ответ на сообщение] — репутация\n"
            "зунда добавить арт НАЗВАНИЕ — добавить арт (админ)\n"
            "зунда добавить песню НАЗВАНИЕ — добавить песню (админ)\n"
            "зунда редкость НАЗВАНИЕ РЕДКОСТЬ — установить редкость (админ)\n"
            "зунда удалить арт НАЗВАНИЕ — удалить арт (админ)\n"
            "зунда удалить песню НАЗВАНИЕ — удалить песню (админ)\n"
            "зунда установить НАЗВАНИЕ — сохранить стикер (админ, ответом на стикер)\n"
            "зунда удалить стикер НАЗВАНИЕ — удалить стикер (админ)"
        )
        return

    if action in ("профиль", "проф"):
        row = db.execute("SELECT * FROM users WHERE user_id=?", (user_id,)).fetchone()
        await message.answer(
            f"👤 Профиль {message.from_user.full_name}\n"
            f"🪙 Зундамонеты: {row['coins']}\n"
            f"⭐ Репутация: {row['reputation']}"
        )
        return

    if action in ("баланс", "монеты"):
        row = db.execute("SELECT coins FROM users WHERE user_id=?", (user_id,)).fetchone()
        await message.answer(f"У тебя {row['coins']} 🪙 зундамонет.")
        return

    if action in ("работа", "ворк"):
        amount = random.randint(10, 40)
        db.execute("UPDATE users SET coins=coins+? WHERE user_id=?", (amount, user_id))
        conn.commit()
        await message.answer(f"Ты поработал и получил {amount} 🪙!")
        return

    if action in ("дейли", "daily"):
        today = date.today().isoformat()
        row = db.execute("SELECT last_daily FROM users WHERE user_id=?", (user_id,)).fetchone()
        if row["last_daily"] == today:
            await message.answer("Ты уже забирал ежедневную награду сегодня. Приходи завтра!")
            return
        amount = 50
        db.execute(
            "UPDATE users SET coins=coins+?, last_daily=? WHERE user_id=?",
            (amount, today, user_id),
        )
        conn.commit()
        await message.answer(f"Ежедневная награда: +{amount} 🪙!")
        return

    if action in ("топ", "топмонет"):
        rows = db.execute(
            "SELECT username,user_id,coins FROM users ORDER BY coins DESC LIMIT 10"
        ).fetchall()
        lines = ["🏆 Топ богачей:"]
        for i, row in enumerate(rows, 1):
            name = ("@" + row["username"]) if row["username"] else f"ID {row['user_id']}"
            lines.append(f"{i}. {name} — {row['coins']} 🪙")
        await message.answer("\n".join(lines))
        return

    if action in ("монетка", "орел", "орёл"):
        await message.answer(random.choice(["🪙 Орёл!", "🪙 Решка!"]))
        return

    if action in ("ии", "ai"):
        if not arg:
            await message.answer("Напиши вопрос после команды: зунда ии привет!")
        else:
            await message.answer(await get_gemini_answer(arg))
        return

    if action in ("стоп",):
        await message.answer("Хорошо, остановились.")
        return

    if action in ("арт", "арты"):
        await send_media(bot, message, "art", arg)
        return

    if action in ("песня", "музыка"):
        await send_media(bot, message, "song", arg)
        return

    if action == "стикеры":
        rows = db.execute("SELECT key FROM bot_settings WHERE key LIKE 'sticker:%' ORDER BY key").fetchall()
        names = [row["key"].split(":", 1)[1] for row in rows]
        await message.answer("Сохранённые стикеры:\n" + ("\n".join(names) if names else "Пока нет."))
        return

    if action == "установить":
        if not is_admin(user_id):
            await message.answer("Эта команда доступна только администраторам.")
            return
        if not arg:
            await message.answer("Ответь на стикер командой: зунда установить НАЗВАНИЕ")
            return
        reply = message.reply_to_message
        if not reply or not reply.sticker:
            await message.answer("Нужно ответить этой командой именно на сообщение со стикером.")
            return
        sticker_name = arg.lower()
        set_setting("sticker:" + sticker_name, reply.sticker.file_id)
        await archive_message_to_channel(bot, reply, f"sticker:{sticker_name}")
        await save_catalog_to_channel(bot)
        await message.answer(f"✅ Стикер «{arg}» сохранён и заархивирован! Вызов: зунда {arg}")
        return

    if action == "удалить" and arg.lower().startswith("стикер "):
        if not is_admin(user_id):
            await message.answer("Эта команда доступна только администраторам.")
            return
        name = arg.split(maxsplit=1)[1].strip().lower()
        db.execute("DELETE FROM bot_settings WHERE key=?", ("sticker:" + name,))
        conn.commit()
        await save_catalog_to_channel(bot)
        await message.answer(f"Стикер «{name}» удалён из каталога (архивная копия в канале сохранена).")
        return

    if action == "добавить":
        if not is_admin(user_id):
            await message.answer("Добавлять арты и песенки могут только администраторы.")
            return
        parts = arg.split(maxsplit=1)
        if len(parts) < 2 or parts[0].lower() not in ("арт", "песню"):
            await message.answer("Формат: зунда добавить арт НАЗВАНИЕ или зунда добавить песню НАЗВАНИЕ. Ответь командой на фото/аудио.")
            return
        kind = "art" if parts[0].lower() == "арт" else "song"
        name = parts[1].strip()
        reply = message.reply_to_message
        if not reply:
            await message.answer("Ответь командой на сообщение с фото (для арта) или аудио (для песни).")
            return
        file_id = None
        if kind == "art":
            if reply.photo:
                file_id = reply.photo[-1].file_id
            elif reply.document and (reply.document.mime_type or "").startswith("image/"):
                file_id = reply.document.file_id
        else:
            if reply.audio:
                file_id = reply.audio.file_id
            elif reply.document and (reply.document.mime_type or "").startswith("audio/"):
                file_id = reply.document.file_id
        if not file_id:
            await message.answer("Не нашёл подходящий файл в сообщении, на которое ты ответил.")
            return
        archive_msg_id = await archive_message_to_channel(bot, reply, f"{kind}:{name}")
        db.execute(
            "INSERT INTO media(kind,name,file_id,owner_id,rarity,reward,archive_message_id) VALUES(?,?,?,?,?,?,?) "
            "ON CONFLICT(kind,name) DO UPDATE SET "
            "file_id=excluded.file_id, "
            "owner_id=excluded.owner_id, "
            "archive_message_id=CASE WHEN excluded.archive_message_id != 0 THEN excluded.archive_message_id ELSE media.archive_message_id END",
            (kind, name, file_id, user_id, "Обычный", 5, archive_msg_id),
        )
        conn.commit()
        await save_catalog_to_channel(bot)
        await message.answer(f"✅ {'Арт' if kind == 'art' else 'Песня'} «{name}» добавлен(а) в библиотеку и облако.")
        return

    if action == "редкость":
        if not is_admin(user_id):
            await message.answer("Назначать редкость могут только администраторы.")
            return
        parts = arg.rsplit(maxsplit=1)
        if len(parts) != 2 or parts[1].lower() not in RARITIES:
            await message.answer("Формат: зунда редкость НАЗВАНИЕ обычный/необычный/редкий/эпический/легендарный")
            return
        name, rarity_key = parts[0], parts[1].lower()
        rarity = RARITY_CANONICAL[rarity_key]
        reward = RARITIES[rarity_key]
        cur = db.execute(
            "UPDATE media SET rarity=?, reward=? WHERE kind='art' AND lower(name)=lower(?)",
            (rarity, reward, name),
        )
        conn.commit()
        if cur.rowcount:
            await save_catalog_to_channel(bot)
            await message.answer(f"✅ Арту «{name}» назначена редкость «{rarity}». Награда: {reward} 🪙.")
        else:
            await message.answer("Арт с таким названием не найден.")
        return

    if action == "удалить":
        if not is_admin(user_id):
            await message.answer("Удалять материалы из общей библиотеки могут только администраторы.")
            return
        parts = arg.split(maxsplit=1)
        if len(parts) != 2 or parts[0].lower() not in ("арт", "песню"):
            await message.answer("Формат: зунда удалить арт НАЗВАНИЕ или зунда удалить песню НАЗВАНИЕ")
            return
        kind = "art" if parts[0].lower() == "арт" else "song"
        cur = db.execute("DELETE FROM media WHERE kind=? AND lower(name)=lower(?)", (kind, parts[1]))
        conn.commit()
        if cur.rowcount:
            await save_catalog_to_channel(bot)
            await message.answer("Материал удалён из каталога (архивная копия в канале сохранена).")
        else:
            await message.answer("Материал не найден.")
        return

    if action in ("реп", "репутация"):
        if not message.reply_to_message or not message.reply_to_message.from_user:
            await message.answer("Ответь на сообщение пользователя командой: зунда реп")
            return
        target_id = message.reply_to_message.from_user.id
        if target_id == user_id:
            await message.answer("Нельзя повышать репутацию самому себе.")
            return
        ensure_user(target_id, message.reply_to_message.from_user.username or "")
        db.execute("UPDATE users SET reputation=reputation+1 WHERE user_id=?", (target_id,))
        conn.commit()
        await message.answer("⭐ Ты повысил репутацию этому пользователю!")
        return

    # Вызов сохранённого стикера: зунда <название>
    sticker_id = get_setting("sticker:" + action.lower())
    if sticker_id:
        await message.answer_sticker(sticker_id)
        return

    await message.answer("Не знаю такую команду. Напиши «зунда помощь».")


async def main():
    global _bot_ref
    if not BOT_TOKEN:
        raise RuntimeError("Не задан BOT_TOKEN в переменных окружения.")
    init_db()
    bot = Bot(token=BOT_TOKEN)
    _bot_ref = bot
    await restore_catalog_from_channel(bot)

    dp = Dispatcher()
    dp.message.register(handle_message, F.text | F.caption)
    logging.info("Зундамон запущен. Администраторов: %s", len(ADMIN_IDS))
    try:
        await dp.start_polling(bot)
    finally:
        _bot_ref = None
        await bot.session.close()
        conn.close()


if __name__ == "__main__":
    asyncio.run(main())
