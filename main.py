import asyncio
import logging
import os
import random
import sqlite3
from datetime import date

from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart
from aiogram.types import Message

logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
DATABASE = os.getenv("DATABASE_PATH", "zundamon.db")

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
    # Миграция старой базы данных.
    columns = {row["name"] for row in db.execute("PRAGMA table_info(media)").fetchall()}
    if "rarity" not in columns:
        db.execute("ALTER TABLE media ADD COLUMN rarity TEXT DEFAULT 'Обычный'")
    if "reward" not in columns:
        db.execute("ALTER TABLE media ADD COLUMN reward INTEGER DEFAULT 5")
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

    if action in ("песня", "песню", "музыка"):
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
        set_setting("sticker:" + arg.lower(), reply.sticker.file_id)
        await message.answer(f"✅ Стикер «{arg}» сохранён! Вызов: зунда {arg}")
        return

    if action == "удалить" and arg.lower().startswith("стикер "):
        if not is_admin(user_id):
            await message.answer("Эта команда доступна только администраторам.")
            return
        name = arg.split(maxsplit=1)[1].strip().lower()
        db.execute("DELETE FROM bot_settings WHERE key=?", ("sticker:" + name,))
        conn.commit()
        await message.answer(f"Стикер «{name}» удалён, если он существовал.")
        return

    if action == "добавить":
        if not is_admin(user_id):
            await message.answer("Добавлять арты и песенки могут только администраторы.")
            return
        parts = arg.split(maxsplit=1)
        if len(parts) < 2 or parts[0].lower() not in ("арт", "песню", "песня"):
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
        db.execute(
            "INSERT INTO media(kind,name,file_id,owner_id,rarity,reward) VALUES(?,?,?,?,?,?) "
            "ON CONFLICT(kind,name) DO UPDATE SET file_id=excluded.file_id, owner_id=excluded.owner_id",
            (kind, name, file_id, user_id, "Обычный", 5),
        )
        conn.commit()
        await message.answer(f"✅ {'Арт' if kind == 'art' else 'Песня'} «{name}» добавлен(а) в библиотеку.")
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
            await message.answer(f"✅ Арту «{name}» назначена редкость «{rarity}». Награда: {reward} 🪙.")
        else:
            await message.answer("Арт с таким названием не найден.")
        return

    if action == "удалить":
        if not is_admin(user_id):
            await message.answer("Удалять материалы из общей библиотеки могут только администраторы.")
            return
        parts = arg.split(maxsplit=1)
        if len(parts) != 2 or parts[0].lower() not in ("арт", "песню", "песню", "песня"):
            await message.answer("Формат: зунда удалить арт НАЗВАНИЕ или зунда удалить песню НАЗВАНИЕ")
            return
        kind = "art" if parts[0].lower() == "арт" else "song"
        cur = db.execute("DELETE FROM media WHERE kind=? AND lower(name)=lower(?)", (kind, parts[1]))
        conn.commit()
        await message.answer("Материал удалён." if cur.rowcount else "Материал не найден.")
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
    if not BOT_TOKEN:
        raise RuntimeError("Не задан BOT_TOKEN в переменных окружения.")
    init_db()
    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher()
    dp.message.register(handle_message, F.text | F.caption)
    logging.info("Зундамон запущен. Администраторов: %s", len(ADMIN_IDS))
    try:
        await dp.start_polling(bot)
    finally:
        await bot.session.close()
        conn.close()


if __name__ == "__main__":
    asyncio.run(main())
