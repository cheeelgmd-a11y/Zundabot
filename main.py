import os
import random
import asyncio
import logging
import sqlite3
from datetime import date

from aiogram import Bot, Dispatcher, F
from aiogram.types import Message
from aiogram.filters import CommandStart
from openai import AsyncOpenAI

logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
ADMIN_ID = int(os.getenv("ADMIN_ID", "0") or "0")
AI_MODEL = os.getenv("AI_MODEL", "gemini-2.5-flash")

if not BOT_TOKEN:
    raise RuntimeError("Не задан BOT_TOKEN в переменных окружения Render.")

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()

db = sqlite3.connect("zundamon.db", check_same_thread=False)
db.row_factory = sqlite3.Row
cur = db.cursor()

cur.executescript("""
CREATE TABLE IF NOT EXISTS users (
    user_id INTEGER PRIMARY KEY,
    username TEXT DEFAULT '',
    name TEXT DEFAULT '',
    coins INTEGER DEFAULT 100,
    reputation INTEGER DEFAULT 0,
    last_daily TEXT DEFAULT '',
    ai_enabled INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS media (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    type TEXT NOT NULL,
    name TEXT NOT NULL,
    file_id TEXT NOT NULL,
    owner_id INTEGER NOT NULL,
    owner_name TEXT DEFAULT '',
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS marriages (
    user1 INTEGER NOT NULL,
    user2 INTEGER NOT NULL,
    PRIMARY KEY(user1, user2)
);
CREATE TABLE IF NOT EXISTS proposals (
    target_id INTEGER PRIMARY KEY,
    proposer_id INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bot_settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS stickers (
    name TEXT PRIMARY KEY COLLATE NOCASE,
    file_id TEXT NOT NULL,
    owner_id INTEGER NOT NULL,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
""")
db.commit()

ai_client = None
if GEMINI_API_KEY:
    ai_client = AsyncOpenAI(
        api_key=GEMINI_API_KEY,
        base_url="https://generativelanguage.googleapis.com/v1beta/openai/"
    )

def ensure_user(user_id: int, username: str = "", name: str = ""):
    cur.execute(
        "INSERT OR IGNORE INTO users(user_id, username, name) VALUES (?, ?, ?)",
        (user_id, username or "", name or "Игрок")
    )
    cur.execute(
        "UPDATE users SET username=?, name=? WHERE user_id=?",
        (username or "", name or "Игрок", user_id)
    )
    db.commit()
    cur.execute("SELECT * FROM users WHERE user_id=?", (user_id,))
    return cur.fetchone()

def change_coins(user_id: int, amount: int):
    cur.execute("UPDATE users SET coins=coins+? WHERE user_id=?", (amount, user_id))
    db.commit()

def is_admin(user_id: int) -> bool:
    return ADMIN_ID != 0 and user_id == ADMIN_ID

def get_target_id(message: Message):
    if message.reply_to_message and message.reply_to_message.from_user:
        return message.reply_to_message.from_user.id
    return None

async def gemini_reply(message: Message, prompt: str):
    if not ai_client:
        await message.reply("ИИ пока не настроен. Добавь GEMINI_API_KEY в переменные Render.")
        return
    try:
        response = await ai_client.chat.completions.create(
            model=AI_MODEL,
            messages=[
                {"role": "system", "content":
                 "Ты Зунда — добрая дружелюбная вымышленная зелёная героиня. "
                 "Общайся на русском, иногда говори «дзун». Будь понятной и доброжелательной."},
                {"role": "user", "content": prompt}
            ],
            temperature=0.8,
            max_tokens=700
        )
        answer = response.choices[0].message.content or "Я задумалась… Попробуй ещё раз, дзун!"
        await message.reply(answer[:4000])
    except Exception:
        logging.exception("Gemini request failed")
        await message.reply("Не получилось связаться с ИИ. Проверь ключ Gemini и логи Render.")

@dp.message(CommandStart())
async def start(message: Message):
    u = message.from_user
    ensure_user(u.id, u.username, u.full_name)
    await message.answer(
        "Привет! Я Зундамон, дзун! 🌱\n"
        "Напиши «зунда помощь», чтобы увидеть команды.\n"
        "Для общения с ИИ включи «зунда ии»."
    )

HELP = """🌱 Команды Зундамон

Профиль и экономика:
зунда профиль | зунда баланс | зунда работа
зунда ежедневка | зунда топ | зунда магазин
зунда купить семечко | зунда инвентарь

Игры:
зунда монетка
зунда репутация (ответом на сообщение)
зунда дуэль (ответом на сообщение)
зунда брак (ответом на сообщение)
зунда согласен | зунда развод

Арты и музыка:
Ответь на фото: зунда добавить арт НАЗВАНИЕ
Ответь на аудио: зунда добавить песню НАЗВАНИЕ
зунда арт [НАЗВАНИЕ] | зунда музыка [НАЗВАНИЕ]
зунда удалить арт НАЗВАНИЕ
зунда удалить песню НАЗВАНИЕ

Стикеры:
Админ отвечает на стикер: зунда установить НАЗВАНИЕ
Например: зунда установить привет
Все вызывают: зунда привет
зунда стикеры — список названий
зунда удалить стикер НАЗВАНИЕ — удалить (админ)

ИИ:
зунда ии | зунда стоп

Добавлять материалы могут все. Удалять свои материалы может автор,
администратор может удалять любые материалы."""

@dp.message(F.text | F.caption)
async def all_messages(message: Message):
    if not message.from_user:
        return
    u = message.from_user
    user = ensure_user(u.id, u.username, u.full_name)
    raw = (message.text or message.caption or "").strip()
    if not raw:
        return

    if raw.lower().startswith("зунда"):
        parts = raw.split()
        if len(parts) < 2:
            await message.reply("Напиши «зунда помощь».")
            return
        command = parts[1].lower()
        args = parts[2:]
        argument = " ".join(args).strip()

        if command in ("помощь", "help", "команды"):
            await message.reply(HELP); return

        if command == "профиль":
            await message.reply(
                f"🌿 Профиль {user['name']}\n🪙 Монеты: {user['coins']}\n"
                f"⭐ Репутация: {user['reputation']}\n🆔 ID: {u.id}"
            ); return

        if command == "баланс":
            await message.reply(f"🪙 У тебя {user['coins']} монет."); return

        if command == "работа":
            reward = random.randint(15, 45)
            change_coins(u.id, reward)
            await message.reply(f"Ты помог Зунде собрать листья и получил {reward} монет! 🌿"); return

        if command == "ежедневка":
            today = date.today().isoformat()
            cur.execute("SELECT last_daily FROM users WHERE user_id=?", (u.id,))
            if cur.fetchone()["last_daily"] == today:
                await message.reply("Ты уже забрал ежедневную награду. Приходи завтра!")
            else:
                cur.execute("UPDATE users SET coins=coins+100, last_daily=? WHERE user_id=?", (today, u.id))
                db.commit()
                await message.reply("🎁 Ежедневная награда: +100 монет!")
            return

        if command == "топ":
            cur.execute("SELECT name, coins FROM users ORDER BY coins DESC LIMIT 10")
            rows = cur.fetchall()
            lines = ["🏆 Топ игроков:"]
            lines += [f"{i}. {r['name']} — {r['coins']} 🪙" for i, r in enumerate(rows, 1)]
            await message.reply("\n".join(lines)); return

        if command == "магазин":
            await message.reply("🛍 Семечко — 50 монет. Купить: зунда купить семечко"); return

        if command == "купить":
            if argument.lower() != "семечко":
                await message.reply("В магазине есть семечко.")
            elif user["coins"] < 50:
                await message.reply("Не хватает монет.")
            else:
                change_coins(u.id, -50)
                await message.reply("Ты купил волшебное семечко! 🌱")
            return

        if command == "инвентарь":
            await message.reply("🎒 Пока инвентарь пуст."); return

        if command == "монетка":
            await message.reply(f"🪙 Выпало: {random.choice(['Орёл', 'Решка'])}!"); return

        if command == "репутация":
            target = get_target_id(message)
            if not target or target == u.id:
                await message.reply("Ответь на сообщение другого пользователя командой «зунда репутация».")
            else:
                ensure_user(target)
                cur.execute("UPDATE users SET reputation=reputation+1 WHERE user_id=?", (target,))
                db.commit()
                await message.reply("⭐ Репутация повышена!")
            return

        if command == "дуэль":
            target = get_target_id(message)
            if not target or target == u.id:
                await message.reply("Ответь на сообщение соперника командой «зунда дуэль».")
            elif random.choice([True, False]):
                change_coins(u.id, 25)
                await message.reply("⚔️ Ты победил и получил 25 монет!")
            else:
                await message.reply("⚔️ В этот раз соперник победил!")
            return

        if command == "брак":
            target = get_target_id(message)
            if not target or target == u.id:
                await message.reply("Ответь на сообщение пользователя командой «зунда брак».")
            else:
                cur.execute("INSERT OR REPLACE INTO proposals(target_id, proposer_id) VALUES (?,?)", (target, u.id))
                db.commit()
                await message.reply("💍 Предложение отправлено! Получатель может написать «зунда согласен».")
            return

        if command == "согласен":
            cur.execute("SELECT proposer_id FROM proposals WHERE target_id=?", (u.id,))
            proposal = cur.fetchone()
            if not proposal:
                await message.reply("У тебя нет ожидающего предложения.")
            else:
                proposer = proposal["proposer_id"]
                cur.execute("INSERT OR IGNORE INTO marriages(user1,user2) VALUES (?,?)",
                            (min(u.id, proposer), max(u.id, proposer)))
                cur.execute("DELETE FROM proposals WHERE target_id=?", (u.id,))
                db.commit()
                await message.reply("💚 Поздравляю! Теперь вы пара!")
            return

        if command == "развод":
            cur.execute("DELETE FROM marriages WHERE user1=? OR user2=?", (u.id, u.id))
            db.commit()
            await message.reply("💔 Брак завершён, если он был."); return

        if command == "ии":
            cur.execute("UPDATE users SET ai_enabled=1 WHERE user_id=?", (u.id,))
            db.commit()
            await message.reply("ИИ включён! Напиши мне сообщение, и я отвечу, дзун!"); return

        if command == "стоп":
            cur.execute("UPDATE users SET ai_enabled=0 WHERE user_id=?", (u.id,))
            db.commit()
            await message.reply("ИИ выключен."); return

        if command == "установить":
            if not is_admin(u.id):
                await message.reply("Устанавливать общие стикеры может только администратор.")
                return
            name = " ".join(args).strip()
            if not name:
                await message.reply("Укажи название: ответь на стикер командой «зунда установить привет».")
                return
            replied = message.reply_to_message
            if not replied or not replied.sticker:
                await message.reply(f"Ответь этой командой на стикер, который хочешь сохранить под названием «{name}».")
                return
            cur.execute(
                "INSERT OR REPLACE INTO stickers(name,file_id,owner_id) VALUES (?,?,?)",
                (name, replied.sticker.file_id, u.id)
            )
            db.commit()
            await message.reply(f"✅ Стикер сохранён под названием «{name}»! Вызов: зунда {name}")
            return

        if command == "стикеры":
            cur.execute("SELECT name FROM stickers ORDER BY name COLLATE NOCASE")
            names = [row["name"] for row in cur.fetchall()]
            if names:
                await message.reply("🎭 Сохранённые стикеры:\n" + "\n".join(f"• {name} — зунда {name}" for name in names))
            else:
                await message.reply("Пока нет сохранённых стикеров.")
            return

        if command == "удалить" and len(args) >= 2 and args[0].lower() == "стикер":
            if not is_admin(u.id):
                await message.reply("Удалять общие стикеры может только администратор.")
                return
            name = " ".join(args[1:]).strip()
            cur.execute("DELETE FROM stickers WHERE name=? COLLATE NOCASE", (name,))
            db.commit()
            await message.reply(f"🗑 Стикер «{name}» удалён." if cur.rowcount else "Стикер с таким названием не найден.")
            return

        if command == "добавить":
            if len(args) < 2:
                await message.reply("Использование: зунда добавить арт НАЗВАНИЕ или зунда добавить песню НАЗВАНИЕ")
                return
            kind, name = args[0].lower(), " ".join(args[1:]).strip()
            replied = message.reply_to_message
            file_id, db_kind = None, None
            if kind == "арт":
                db_kind = "art"
                if replied and replied.photo:
                    file_id = replied.photo[-1].file_id
                elif message.photo:
                    file_id = message.photo[-1].file_id
            elif kind == "песня":
                db_kind = "song"
                if replied and replied.audio:
                    file_id = replied.audio.file_id
                elif replied and replied.voice:
                    file_id = replied.voice.file_id
                elif replied and replied.document and (replied.document.mime_type or "").startswith("audio/"):
                    file_id = replied.document.file_id
                elif message.audio:
                    file_id = message.audio.file_id
            else:
                await message.reply("Укажи тип: арт или песня."); return
            if not name:
                await message.reply("Добавь название материала."); return
            if not file_id:
                await message.reply("Сначала отправь фото или аудио, затем ответь на него командой добавления."); return
            cur.execute("INSERT INTO media(type,name,file_id,owner_id,owner_name) VALUES (?,?,?,?,?)",
                        (db_kind, name, file_id, u.id, u.full_name[:60]))
            db.commit()
            await message.reply(f"✅ «{name}» добавлено! Автор: {u.full_name}")
            return

        if command == "удалить":
            if len(args) < 2:
                await message.reply("Использование: зунда удалить арт НАЗВАНИЕ или зунда удалить песню НАЗВАНИЕ"); return
            kind, name = args[0].lower(), " ".join(args[1:]).strip()
            if kind not in ("арт", "песня"):
                await message.reply("Укажи тип: арт или песня."); return
            db_kind = "art" if kind == "арт" else "song"
            if is_admin(u.id):
                cur.execute("DELETE FROM media WHERE type=? AND name=?", (db_kind, name))
            else:
                cur.execute("DELETE FROM media WHERE type=? AND name=? AND owner_id=?", (db_kind, name, u.id))
            count = cur.rowcount
            db.commit()
            await message.reply(f"🗑 Удалено: {name}" if count else "Не нашёл твой материал с таким названием. Чужие материалы может удалять администратор.")
            return

        if command == "арт":
            if argument:
                cur.execute("SELECT * FROM media WHERE type='art' AND name=? ORDER BY id DESC LIMIT 1", (argument,))
            else:
                cur.execute("SELECT * FROM media WHERE type='art' ORDER BY RANDOM() LIMIT 1")
            item = cur.fetchone()
            if item:
                await message.answer_photo(item["file_id"], caption=f"🎨 {item['name']}\\nАвтор: {item['owner_name']}")
            else:
                await message.reply("Артов пока нет. Ответь на фото командой «зунда добавить арт НАЗВАНИЕ».")
            return

        if command in ("музыка", "песня"):
            if argument:
                cur.execute("SELECT * FROM media WHERE type='song' AND name=? ORDER BY id DESC LIMIT 1", (argument,))
            else:
                cur.execute("SELECT * FROM media WHERE type='song' ORDER BY RANDOM() LIMIT 1")
            item = cur.fetchone()
            if item:
                await message.answer_audio(item["file_id"], caption=f"🎵 {item['name']}\\nАвтор: {item['owner_name']}")
            else:
                await message.reply("Музыкальная библиотека пока пуста.")
            return

        # Любое сохранённое название после префикса «зунда» вызывает соответствующий стикер.
        sticker_name = " ".join(parts[1:]).strip()
        cur.execute("SELECT file_id FROM stickers WHERE name=? COLLATE NOCASE", (sticker_name,))
        saved_sticker = cur.fetchone()
        if saved_sticker:
            await message.answer_sticker(saved_sticker["file_id"])
            return

        # Старый короткий вызов «зунда пр» оставлен для совместимости.
        if command == "пр":
            cur.execute("SELECT file_id FROM stickers WHERE name='пр' COLLATE NOCASE")
            saved_sticker = cur.fetchone()
            if saved_sticker:
                await message.answer_sticker(saved_sticker["file_id"])
                return

        await message.reply("Не знаю такую команду. Напиши «зунда помощь».")
        return

    cur.execute("SELECT ai_enabled FROM users WHERE user_id=?", (u.id,))
    if cur.fetchone()["ai_enabled"]:
        await gemini_reply(message, raw)

async def main():
    await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(main())
