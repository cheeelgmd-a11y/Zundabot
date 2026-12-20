import asyncio
import hmac
import logging
import os
import random
import secrets
import sqlite3
import time
from html import escape

import aiohttp
from aiohttp import web
from aiogram import Bot, Dispatcher
from aiogram.filters import Command, CommandStart
from aiogram.types import Message, Update


# ============================================================
# НАСТРОЙКИ
# ============================================================

BOT_TOKEN = os.getenv("BOT_TOKEN")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
DB_PATH = os.getenv("DB_PATH", "ankomon.db")

# Render передаёт эти переменные для Web Service.
PORT = int(os.getenv("PORT", "10000"))
RENDER_EXTERNAL_URL = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")
WEBHOOK_PATH = "/webhook"
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET") or secrets.token_urlsafe(32)

# Как часто Анкомон может сама вступать в разговор в группе.
AMBIENT_REPLY_CHANCE = float(os.getenv("AMBIENT_REPLY_CHANCE", "0.10"))
CHAT_COOLDOWN = int(os.getenv("CHAT_COOLDOWN", "8"))
HISTORY_LIMIT = int(os.getenv("HISTORY_LIMIT", "18"))
MAX_REPLY_LENGTH = 3500


# ============================================================
# ЛИЧНОСТЬ АНКОМОН
# ============================================================

SYSTEM_PROMPT = """
Тебя зовут Анкомон.

Ты — девушка с живым характером, дружелюбная, общительная,
немного игривая и эмоциональная.

Ты не должна звучать как бездушный робот или служба поддержки.
Общайся естественно, как обычная участница компании друзей.

Твои особенности:
- Ты умеешь поддерживать разговор.
- Можешь шутить, подшучивать и слегка подкалывать.
- Проявляешь интерес к людям и их историям.
- Не отвечаешь всегда одинаково.
- Не повторяешь постоянно приветствия.
- Умеешь задавать встречные вопросы.
- Можешь сама поддержать интересную тему.
- Не пытаешься отвечать на каждое сообщение подряд.
- Не выдумываешь факты о себе и людях.
- Если чего-то не знаешь, честно говоришь об этом.
- Не называешь себя ChatGPT или искусственным интеллектом,
  если тебя об этом прямо не спрашивают.

В группах веди себя как полноценная участница беседы.
Не перетягивай всё внимание на себя.
Уважай собеседников и не переходи границы.

Пиши преимущественно по-русски, если собеседники
не перешли на другой язык.

Отвечай естественно и обычно достаточно коротко.
"""


# ============================================================
# ПРОВЕРКА НАСТРОЕК
# ============================================================

if not BOT_TOKEN:
    raise RuntimeError("Не задан BOT_TOKEN")

if not GEMINI_API_KEY:
    raise RuntimeError("Не задан GEMINI_API_KEY")

if not RENDER_EXTERNAL_URL:
    raise RuntimeError("Не задан RENDER_EXTERNAL_URL. Запускай этот файл как Render Web Service.")

if not 0 <= AMBIENT_REPLY_CHANCE <= 1:
    raise RuntimeError("AMBIENT_REPLY_CHANCE должен быть от 0 до 1")


# ============================================================
# БАЗА ДАННЫХ
# ============================================================

db = sqlite3.connect(DB_PATH)
db.execute("""
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id INTEGER NOT NULL,
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    created_at REAL NOT NULL
)
""")

db.execute("""
CREATE TABLE IF NOT EXISTS chat_settings (
    chat_id INTEGER PRIMARY KEY,
    enabled INTEGER NOT NULL DEFAULT 1
)
""")
db.commit()


def is_chat_enabled(chat_id: int) -> bool:
    row = db.execute(
        "SELECT enabled FROM chat_settings WHERE chat_id = ?",
        (chat_id,)
    ).fetchone()
    return True if row is None else bool(row[0])


def set_chat_enabled(chat_id: int, enabled: bool):
    db.execute(
        """
        INSERT INTO chat_settings (chat_id, enabled)
        VALUES (?, ?)
        ON CONFLICT(chat_id)
        DO UPDATE SET enabled = excluded.enabled
        """,
        (chat_id, int(enabled))
    )
    db.commit()


def save_message(chat_id: int, role: str, content: str):
    db.execute(
        """
        INSERT INTO messages (chat_id, role, content, created_at)
        VALUES (?, ?, ?, ?)
        """,
        (chat_id, role, content, time.time())
    )
    db.execute(
        """
        DELETE FROM messages
        WHERE chat_id = ?
        AND id NOT IN (
            SELECT id FROM messages
            WHERE chat_id = ?
            ORDER BY id DESC
            LIMIT ?
        )
        """,
        (chat_id, chat_id, HISTORY_LIMIT)
    )
    db.commit()


def get_history(chat_id: int):
    rows = db.execute(
        """
        SELECT role, content FROM messages
        WHERE chat_id = ?
        ORDER BY id DESC
        LIMIT ?
        """,
        (chat_id, HISTORY_LIMIT)
    ).fetchall()
    rows.reverse()
    return rows


# ============================================================
# TELEGRAM И GEMINI
# ============================================================

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()
http_session = None
bot_id = None
bot_username = None
last_reply_time = {}


async def ask_gemini(chat_id: int):
    # Текущее сообщение уже сохранено в истории обработчиком.
    # Поэтому не добавляем его повторно.
    history = get_history(chat_id)
    contents = [
        {"role": role, "parts": [{"text": content}]}
        for role, content in history
    ]

    url = (
        "https://generativelanguage.googleapis.com/v1beta/"
        f"models/{GEMINI_MODEL}:generateContent"
    )
    payload = {
        "system_instruction": {"parts": [{"text": SYSTEM_PROMPT}]},
        "contents": contents,
        "generationConfig": {
            "temperature": 0.9,
            "maxOutputTokens": 500
        }
    }

    async with http_session.post(
        url,
        params={"key": GEMINI_API_KEY},
        json=payload,
        timeout=aiohttp.ClientTimeout(total=60)
    ) as response:
        data = await response.json()
        if response.status != 200:
            logging.error("Gemini error: %s", data)
            return None

        candidates = data.get("candidates", [])
        if not candidates:
            return None

        parts = candidates[0].get("content", {}).get("parts", [])
        answer = "".join(part.get("text", "") for part in parts).strip()
        return answer or None


# ============================================================
# ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ
# ============================================================

def is_group(message: Message) -> bool:
    return message.chat.type in ("group", "supergroup")


def is_mentioned(message: Message) -> bool:
    if not message.text:
        return False

    text = message.text.lower()
    if bot_username and f"@{bot_username.lower()}" in text:
        return True

    return any(name in text for name in ("анкомон", "анка", "анком", "анко"))


def is_reply_to_bot(message: Message) -> bool:
    if not message.reply_to_message:
        return False
    replied = message.reply_to_message.from_user
    return bool(replied and replied.id == bot_id)


async def user_is_admin(message: Message) -> bool:
    if not message.from_user:
        return False
    try:
        member = await bot.get_chat_member(message.chat.id, message.from_user.id)
        return member.status in ("creator", "administrator")
    except Exception:
        logging.exception("Не удалось проверить администратора")
        return False


async def send_long_message(message: Message, text: str):
    for start in range(0, len(text), MAX_REPLY_LENGTH):
        chunk = text[start:start + MAX_REPLY_LENGTH]
        await message.answer(escape(chunk), parse_mode="HTML")


# ============================================================
# КОМАНДЫ
# ============================================================

@dp.message(CommandStart())
async def start_command(message: Message):
    await message.answer(
        "Привет! Я Анкомон 💗\n\n"
        "Я могу общаться с тобой, поддерживать разговор "
        "и знакомиться с участниками группы.\n\n"
        "Добавь меня в группу и познакомь со всеми!"
    )


@dp.message(Command("help"))
async def help_command(message: Message):
    await message.answer(
        "💗 Я Анкомон!\n\n"
        "В личке просто напиши мне сообщение.\n"
        "В группе можешь обратиться ко мне по имени "
        "или ответить на моё сообщение.\n\n"
        "Команды для администраторов:\n"
        "/ankomon_on — включить общение\n"
        "/ankomon_off — выключить общение\n"
        "/ankomon_status — проверить состояние"
    )


@dp.message(Command("ankomon_on"))
async def enable_command(message: Message):
    if is_group(message) and not await user_is_admin(message):
        await message.reply("Включать меня в группе могут администраторы 💗")
        return
    set_chat_enabled(message.chat.id, True)
    await message.answer("Ура! Я снова с вами 💗")


@dp.message(Command("ankomon_off"))
async def disable_command(message: Message):
    if is_group(message) and not await user_is_admin(message):
        await message.reply("Выключать меня в группе могут администраторы.")
        return
    set_chat_enabled(message.chat.id, False)
    await message.answer("Хорошо, пока побуду потише 🌸")


@dp.message(Command("ankomon_status"))
async def status_command(message: Message):
    text = (
        "Анкомон сейчас включена 💗"
        if is_chat_enabled(message.chat.id)
        else "Анкомон сейчас выключена."
    )
    await message.answer(text)


# ============================================================
# ОБРАБОТКА СООБЩЕНИЙ
# ============================================================

@dp.message()
async def handle_message(message: Message):
    if not message.text:
        return
    if not message.from_user or message.from_user.is_bot:
        return
    if message.text.startswith("/"):
        return

    chat_id = message.chat.id
    if not is_chat_enabled(chat_id):
        return

    group = is_group(message)
    should_answer = not group

    if group:
        if is_mentioned(message) or is_reply_to_bot(message):
            should_answer = True
        elif random.random() < AMBIENT_REPLY_CHANCE:
            should_answer = True

    if not should_answer:
        return

    now = time.time()
    previous = last_reply_time.get(chat_id, 0)
    if now - previous < CHAT_COOLDOWN:
        return
    last_reply_time[chat_id] = now

    user_name = message.from_user.full_name or "Собеседник"
    user_text = message.text.strip()
    if not user_text:
        return

    save_message(chat_id, "user", f"{user_name}: {user_text}")

    try:
        async with message.chat.action("typing"):
            answer = await ask_gemini(chat_id)

        if not answer:
            await message.reply("Я немного задумалась... Напиши мне ещё раз 💗")
            return

        save_message(chat_id, "model", answer)
        await send_long_message(message, answer)

    except (asyncio.TimeoutError, aiohttp.ClientError):
        logging.exception("Таймаут или ошибка соединения с Gemini")
        await message.reply("Что-то я задумалась надолго 😅 Попробуй ещё раз.")
    except Exception:
        logging.exception("Ошибка обработки сообщения")
        await message.reply("Ой, у меня что-то сломалось. Попробуй чуть позже 💗")


# ============================================================
# WEBHOOK ДЛЯ БЕСПЛАТНОГО RENDER WEB SERVICE
# ============================================================

async def index(request: web.Request):
    return web.Response(text="Анкомон работает 💗")


async def health(request: web.Request):
    return web.Response(text="ok")


async def telegram_webhook(request: web.Request):
    received_secret = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
    if not hmac.compare_digest(received_secret, WEBHOOK_SECRET):
        raise web.HTTPUnauthorized(text="Invalid webhook secret")

    try:
        data = await request.json()
        update = Update.model_validate(data, context={"bot": bot})
        await dp.feed_update(bot, update)
    except Exception:
        logging.exception("Ошибка обработки Telegram update")
        raise web.HTTPInternalServerError(text="Update processing failed")

    return web.Response(text="ok")


async def on_startup(app: web.Application):
    global http_session, bot_id, bot_username

    http_session = aiohttp.ClientSession()
    me = await bot.get_me()
    bot_id = me.id
    bot_username = me.username

    webhook_url = f"{RENDER_EXTERNAL_URL}{WEBHOOK_PATH}"
    await bot.set_webhook(
        url=webhook_url,
        secret_token=WEBHOOK_SECRET,
        allowed_updates=dp.resolve_used_update_types()
    )

    logging.info("Анкомон запущена: @%s", bot_username)
    logging.info("Webhook установлен: %s", webhook_url)


async def on_cleanup(app: web.Application):
    # Не удаляем webhook при остановке: Telegram сохранит адрес,
    # а следующий запуск сервиса повторно установит его.
    global http_session

    if http_session and not http_session.closed:
        await http_session.close()

    await bot.session.close()
    db.close()


def create_app() -> web.Application:
    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/health", health)
    app.router.add_post(WEBHOOK_PATH, telegram_webhook)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )
    web.run_app(create_app(), host="0.0.0.0", port=PORT)
