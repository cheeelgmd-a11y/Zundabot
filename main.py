import asyncio
import json
import logging
import os
import random
import sqlite3
import time
from pathlib import Path

from aiogram import Bot, Dispatcher, F
from aiogram.types import Message
from openai import AsyncOpenAI

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("zundamon")

BOT_TOKEN = os.getenv("BOT_TOKEN")
ADMIN_ID = int(os.getenv("ADMIN_ID", "0"))
DB_PATH = os.getenv("DB_PATH", "zunda.db")

# Gemini offers an OpenAI-compatible API endpoint.
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
AI_MODEL = os.getenv("AI_MODEL", "gemini-3.8-flash")

client = (
    AsyncOpenAI(
        api_key=GEMINI_API_KEY,
        base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
    )
    if GEMINI_API_KEY
    else None
)

db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.row_factory = sqlite3.Row
db.execute("PRAGMA journal_mode=WAL")
db.executescript("""
CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY,
    coins INTEGER NOT NULL DEFAULT 0,
    xp INTEGER NOT NULL DEFAULT 0,
    daily INTEGER NOT NULL DEFAULT 0,
    work INTEGER NOT NULL DEFAULT 0,
    rep INTEGER NOT NULL DEFAULT 0,
    partner INTEGER,
    item INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS settings (
    id INTEGER PRIMARY KEY,
    ai INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS history (
    id INTEGER PRIMARY KEY,
    messages TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS media (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    file TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS proposals (
    id INTEGER PRIMARY KEY,
    target INTEGER NOT NULL
);
""")
db.commit()

dp = Dispatcher()
last_message = {}
HELP = """🌱 Команды Зундамон

зунда помощь — список команд
зунда профиль — профиль и баланс
зунда баланс — количество зундакоинов
зунда работа — заработать монеты (раз в час)
зунда ежедневка — награда раз в сутки
зунда топ — рейтинг по монетам
зунда магазин — магазин
зунда купить — купить листочек за 50 монет
зунда инвентарь — твои предметы
зунда арт — случайный SFW-арт
зунда песня — случайная песня
зунда песня НАЗВАНИЕ — выбрать песню
зунда музыка — список песен
зунда ии — включить Зунда-ИИ
зунда стоп — выключить Зунда-ИИ
зунда репутация — ответом на сообщение
зунда брак — ответом на сообщение
зунда согласен — принять предложение
зунда развод — расторгнуть брак
зунда дуэль — ответом на сообщение
зунда монетка — орёл или решка

Команды администратора:
Ответь на фото: зунда добавить арт НАЗВАНИЕ
Ответь на аудио: зунда добавить песню НАЗВАНИЕ
"""

SYSTEM_PROMPT = (
    "Ты Зунда (Зундамон) — милая, дружелюбная зелёная вымышленная героиня. "
    "Всегда представляйся Зундой, если тебя спрашивают, кто ты. "
    "Общайся на русском языке, тепло и немного игриво; иногда используй «дзун» "
    "и зелёные эмодзи, но не в каждом предложении. Не утверждай, что ты реальный "
    "человек. Уважай собеседника, не выдавай выдуманные факты за настоящие."
)

def get_user(uid: int):
    db.execute("INSERT OR IGNORE INTO users(id) VALUES(?)", (uid,))
    db.commit()
    return db.execute("SELECT * FROM users WHERE id=?", (uid,)).fetchone()

def update_user(uid: int, fields: str, values=()):
    db.execute(f"UPDATE users SET {fields} WHERE id=?", (*values, uid))
    db.commit()

def ai_enabled(uid: int) -> bool:
    row = db.execute("SELECT ai FROM settings WHERE id=?", (uid,)).fetchone()
    return bool(row and row["ai"])

def set_ai(uid: int, enabled: bool):
    db.execute(
        "INSERT INTO settings(id, ai) VALUES(?, ?) "
        "ON CONFLICT(id) DO UPDATE SET ai=excluded.ai",
        (uid, int(enabled)),
    )
    db.commit()

async def answer_with_ai(message: Message, uid: int, text: str):
    if client is None:
        await message.answer(
            "Дзун! Для Зунда-ИИ пока не добавлен GEMINI_API_KEY в Render."
        )
        return
    now = time.time()
    if now - last_message.get(("ai", uid), 0) < 2:
        return
    last_message[("ai", uid)] = now

    row = db.execute("SELECT messages FROM history WHERE id=?", (uid,)).fetchone()
    history = json.loads(row["messages"]) if row else []
    # Keep only recent turns so the prompt does not grow without limit.
    history = history[-10:]
    try:
        result = await client.chat.completions.create(
            model=AI_MODEL,
            messages=[
                {"role": "system", "content": SYSTEM_PROMPT},
                *history,
                {"role": "user", "content": text[:4000]},
            ],
            temperature=0.8,
            max_tokens=500,
        )
        reply = result.choices[0].message.content or "Дзун, я немного задумалась! 💚"
        history.extend([
            {"role": "user", "content": text[:4000]},
            {"role": "assistant", "content": reply[:4000]},
        ])
        db.execute(
            "INSERT INTO history(id, messages) VALUES(?, ?) "
            "ON CONFLICT(id) DO UPDATE SET messages=excluded.messages",
            (uid, json.dumps(history[-12:], ensure_ascii=False)),
        )
        db.commit()
        await message.answer(reply[:4000], parse_mode=None)
    except Exception:
        log.exception("Gemini request failed")
        await message.answer(
            "Ой, дзун! Зунда сейчас не смогла связаться с нейросетью. "
            "Проверь API-ключ, лимиты и модель в настройках Render."
        )

@dp.message(F.text | F.caption)
async def handle_message(message: Message):
    if not message.from_user or message.from_user.is_bot:
        return

    uid = message.from_user.id
    current_user = get_user(uid)
    text = (message.text or message.caption or "").strip()
    lowered = text.lower()
    now = int(time.time())

    # Commands must start with "зунда". In AI mode, ordinary text is sent to Gemini.
    if not (lowered == "зунда" or lowered.startswith("зунда ")):
        if message.text and not lowered.startswith("/") and ai_enabled(uid):
            await answer_with_ai(message, uid, message.text)
        elif message.text and not lowered.startswith("/") and now - last_message.get(("xp", uid), 0) >= 60:
            update_user(uid, "xp=xp+1")
            last_message[("xp", uid)] = now
        return

    command_text = text[5:].strip()
    parts = command_text.split(maxsplit=1)
    command = parts[0].lower() if parts else "помощь"
    argument = parts[1].strip() if len(parts) > 1 else ""

    if command in ("помощь", "help"):
        await message.answer(HELP)

    elif command in ("профиль", "баланс"):
        partner = current_user["partner"] or "нет"
        await message.answer(
            f"🌱 {message.from_user.first_name}\n"
            f"🪙 Зундакоины: {current_user['coins']}\n"
            f"⭐ Уровень: {1 + current_user['xp'] // 20} "
            f"(опыт: {current_user['xp']})\n"
            f"💚 Репутация: {current_user['rep']}\n"
            f"💍 Партнёр ID: {partner}"
        )

    elif command in ("работа", "ежедневка"):
        field = "work" if command == "работа" else "daily"
        delay = 3600 if field == "work" else 86400
        amount = random.randint(10, 30) if field == "work" else 100
        elapsed = now - current_user[field]
        if elapsed < delay:
            remaining = delay - elapsed
            await message.answer(f"Подожди ещё примерно {max(1, remaining // 60)} мин., дзун!")
        else:
            update_user(uid, f"{field}=?, coins=coins+?", (now, amount))
            await message.answer(f"🪙 Тебе начислено {amount} зундакоинов!")

    elif command == "топ":
        rows = db.execute(
            "SELECT id, coins FROM users ORDER BY coins DESC LIMIT 10"
        ).fetchall()
        lines = [f"{i}. ID {row['id']}: {row['coins']} 🪙" for i, row in enumerate(rows, 1)]
        await message.answer("🏆 Топ Зундамон:\n" + ("\n".join(lines) or "Пока пусто."))

    elif command == "магазин":
        await message.answer("🛒 Магазин:\n🍃 Листочек — 50 зундакоинов.\nКоманда: зунда купить")

    elif command == "купить":
        if current_user["coins"] < 50:
            await message.answer("Не хватает зундакоинов, дзун!")
        else:
            update_user(uid, "coins=coins-50, item=item+1")
            await message.answer("🍃 Ты купил листочек!")

    elif command == "инвентарь":
        await message.answer(f"🎒 Твой инвентарь:\n🍃 Листочки: {current_user['item']}")

    elif command == "монетка":
        await message.answer(random.choice(["🪙 Орёл!", "🪙 Решка!"]))

    elif command in ("арт", "песня", "музыка"):
        kind = "art" if command == "арт" else "song"
        rows = db.execute("SELECT * FROM media WHERE kind=? ORDER BY id", (kind,)).fetchall()
        if command == "музыка":
            names = [row["name"] for row in rows]
            await message.answer("🎵 Музыка Зундамон:\n" + ("\n".join(names) if names else "Библиотека пока пуста."))
            return
        if argument:
            rows = [row for row in rows if row["name"].casefold() == argument.casefold()]
        if not rows:
            await message.answer("Пока такого файла нет в библиотеке, дзун!")
            return
        selected = random.choice(rows)
        if kind == "art":
            await message.answer_photo(selected["file"], caption=selected["name"])
        else:
            await message.answer_audio(selected["file"], caption=selected["name"])

    elif command == "добавить":
        if uid != ADMIN_ID or ADMIN_ID == 0:
            await message.answer("Эта команда доступна только администратору.")
            return
        if not message.reply_to_message:
            await message.answer("Ответь командой на фото или аудиофайл.")
            return
        add_parts = argument.split(maxsplit=1)
        if len(add_parts) != 2:
            await message.answer("Формат: зунда добавить арт НАЗВАНИЕ или зунда добавить песню НАЗВАНИЕ")
            return
        media_type, name = add_parts[0].lower(), add_parts[1]
        replied = message.reply_to_message
        if media_type == "арт" and replied.photo:
            kind, file_id = "art", replied.photo[-1].file_id
        elif media_type in ("песню", "песня") and replied.audio:
            kind, file_id = "song", replied.audio.file_id
        else:
            await message.answer("Для арта нужно фото, для песни — аудиофайл.")
            return
        db.execute(
            "INSERT INTO media(kind, name, file) VALUES(?, ?, ?)",
            (kind, name, file_id),
        )
        db.commit()
        await message.answer("Добавлено! Для артов используй только безопасные SFW-изображения 💚")

    elif command == "ии":
        if client is None:
            await message.answer("Дзун! Сначала добавь GEMINI_API_KEY в Environment на Render.")
            return
        set_ai(uid, True)
        await message.answer(
            "Зунда-а-а! 💚 Я Зунда, твоя зелёная подружка! "
            "Теперь можешь просто писать мне. Чтобы выключить меня: зунда стоп."
        )

    elif command == "стоп":
        set_ai(uid, False)
        await message.answer("Хорошо! Зунда пока помолчит. До встречи, дзун! 🌱")

    elif command in ("репутация", "брак", "дуэль"):
        target_message = message.reply_to_message
        target_user = target_message.from_user if target_message else None
        if not target_user or target_user.is_bot or target_user.id == uid:
            await message.answer("Ответь этой командой на сообщение другого участника.")
            return
        target_id = target_user.id
        target_data = get_user(target_id)

        if command == "репутация":
            update_user(target_id, "rep=rep+1")
            await message.answer("💚 Репутация участника увеличена на 1!")
        elif command == "дуэль":
            winner = random.choice([message.from_user.first_name, target_user.first_name])
            await message.answer(f"⚔️ В дуэли победил(а): {winner}!")
        elif current_user["partner"] or target_data["partner"]:
            await message.answer("Кто-то из вас уже состоит в браке.")
        else:
            db.execute(
                "INSERT INTO proposals(id, target) VALUES(?, ?) "
                "ON CONFLICT(id) DO UPDATE SET target=excluded.target",
                (uid, target_id),
            )
            db.commit()
            await message.answer("💍 Предложение отправлено! Второму участнику нужно написать: зунда согласен")

    elif command == "согласен":
        proposal = db.execute("SELECT id FROM proposals WHERE target=?", (uid,)).fetchone()
        if not proposal:
            await message.answer("У тебя нет активного предложения, дзун!")
            return
        other_id = proposal["id"]
        other_data = get_user(other_id)
        if current_user["partner"] or other_data["partner"]:
            await message.answer("Кто-то из вас уже состоит в браке.")
            return
        update_user(uid, "partner=?", (other_id,))
        update_user(other_id, "partner=?", (uid,))
        db.execute("DELETE FROM proposals WHERE id IN (?, ?)", (uid, other_id))
        db.commit()
        await message.answer("💍 Поздравляю! Теперь вы пара Зундамон!")

    elif command == "развод":
        partner_id = current_user["partner"]
        if partner_id:
            update_user(partner_id, "partner=NULL")
            update_user(uid, "partner=NULL")
            await message.answer("💔 Брак расторгнут.")
        else:
            await message.answer("Ты пока не состоишь в браке.")

    else:
        await message.answer("Не знаю такую команду, дзун! Напиши «зунда помощь».")

async def main():
    if not BOT_TOKEN:
        raise RuntimeError("Не задана переменная окружения BOT_TOKEN в Render.")
    bot = Bot(token=BOT_TOKEN)
    try:
        await dp.start_polling(bot)
    finally:
        await bot.session.close()
        db.close()

if __name__ == "__main__":
    asyncio.run(main())
