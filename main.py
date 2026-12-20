from aiogram.types import Message
from aiogram.utils.backoff import BackoffConfig

logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
DATABASE = os.getenv("DATABASE_PATH", "zundamon.db")
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()

# Яндекс Диск (REST API)
YANDEX_DISK_TOKEN = os.getenv("YANDEX_DISK_TOKEN", "").strip()
YANDEX_DISK_PATH = os.getenv("YANDEX_DISK_PATH", "app:/zundamon/catalog.json").strip()
YANDEX_DISK_API = "https://cloud-api.yandex.net/v1/disk/resources"

STORAGE_CHANNEL_RAW = os.getenv("STORAGE_CHANNEL_ID", "").strip()
STORAGE_CHANNEL_ID: int | None = None
if STORAGE_CHANNEL_RAW:
    try:
        STORAGE_CHANNEL_ID = int(STORAGE_CHANNEL_RAW)
    except ValueError:
        logging.warning("Некорректный STORAGE_CHANNEL_ID: %s", STORAGE_CHANNEL_RAW)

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


def zunda_text(text: str) -> str:
    cleaned = re.sub(r"(?<!\.)\.(?=\s|$|\n)", "", text)
    lines = [line.rstrip() for line in cleaned.splitlines()]
    return "\n".join(lines).strip()
