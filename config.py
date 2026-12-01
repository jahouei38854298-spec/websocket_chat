import os
from pathlib import Path

from dotenv import load_dotenv


# مسیر اصلی پروژه
BASE_DIR = Path(__file__).resolve().parent


# ==========================================
# 1. تشخیص محیط اجرا
# ==========================================

APP_ENV = os.getenv(
    "APP_ENV",
    "development"
).strip().lower()

if APP_ENV not in {"development", "production"}:
    raise RuntimeError(
        "APP_ENV must be development or production."
    )


# ==========================================
# 2. بارگذاری فایل تنظیمات محیط
# ==========================================

if APP_ENV == "development":
    ENV_FILE = BASE_DIR / ".env"
else:
    ENV_FILE = BASE_DIR / ".env.production"

if ENV_FILE.is_file():
    load_dotenv(
        dotenv_path=ENV_FILE,
        override=False
    )


# ==========================================
# 3. توابع اعتبارسنجی
# ==========================================

def get_required_value(name):

    value = os.getenv(name)

    if value is None or not value.strip():
        raise RuntimeError(
            f"Required environment variable is missing: {name}"
        )

    return value.strip()


def get_integer(name, default):

    raw_value = os.getenv(name, str(default))

    try:
        return int(raw_value)
    except ValueError as error:
        raise RuntimeError(
            f"{name} must be an integer."
        ) from error


def get_boolean(name, default):

    raw_value = os.getenv(
        name,
        str(default)
    ).strip().lower()

    if raw_value == "true":
        return True

    if raw_value == "false":
        return False

    raise RuntimeError(
        f"{name} must be true or false."
    )


# ==========================================
# 4. تنظیمات دیتابیس
# ==========================================

DB_HOST = os.getenv(
    "DB_HOST",
    "localhost"
).strip()

DB_PORT = get_integer(
    "DB_PORT",
    3306
)

DB_NAME = get_required_value("DB_NAME")
DB_USER = get_required_value("DB_USER")
DB_PASSWORD = get_required_value("DB_PASSWORD")


# ==========================================
# 5. محدودیت زمانی دیتابیس
# ==========================================

DB_CONNECT_TIMEOUT = get_integer(
    "DB_CONNECT_TIMEOUT",
    10
)

DB_READ_TIMEOUT = get_integer(
    "DB_READ_TIMEOUT",
    60
)

DB_WRITE_TIMEOUT = get_integer(
    "DB_WRITE_TIMEOUT",
    60
)

if DB_PORT <= 0 or DB_PORT > 65535:
    raise RuntimeError("DB_PORT is invalid.")

if any(value <= 0 for value in (
    DB_CONNECT_TIMEOUT,
    DB_READ_TIMEOUT,
    DB_WRITE_TIMEOUT
)):
    raise RuntimeError(
        "Database timeout values must be positive."
    )


# ==========================================
# 6. تنظیمات نشست کاربران
# ==========================================

SESSION_SECRET_KEY = get_required_value(
    "SESSION_SECRET_KEY"
)

if len(SESSION_SECRET_KEY) < 32:
    raise RuntimeError(
        "SESSION_SECRET_KEY must contain at least 32 characters."
    )


# ==========================================
# 7. تنظیمات Frontend
# ==========================================

if APP_ENV == "development":
    FRONTEND_ORIGIN = os.getenv(
        "FRONTEND_ORIGIN",
        "http://127.0.0.1:5500"
    ).strip().rstrip("/")
else:
    FRONTEND_ORIGIN = get_required_value(
        "FRONTEND_ORIGIN"
    ).rstrip("/")

if not FRONTEND_ORIGIN.startswith(("http://", "https://")):
    raise RuntimeError(
        "FRONTEND_ORIGIN must be a valid HTTP or HTTPS origin."
    )


# ==========================================
# 8. تنظیمات Cookie
# ==========================================

COOKIE_SECURE = get_boolean(
    "COOKIE_SECURE",
    "true" if APP_ENV == "production" else "false"
)

if APP_ENV == "production" and not COOKIE_SECURE:
    raise RuntimeError(
        "COOKIE_SECURE must be true in production."
    )


if APP_ENV == "production" and not FRONTEND_ORIGIN.startswith("https://"):
    raise RuntimeError(
        "FRONTEND_ORIGIN must use HTTPS in production."
    )


# ==========================================
# 9. تنظیمات Logging
# ==========================================

LOG_LEVEL = os.getenv(
    "LOG_LEVEL",
    "INFO"
).strip().upper()

if LOG_LEVEL not in {
    "DEBUG",
    "INFO",
    "WARNING",
    "ERROR",
    "CRITICAL"
}:
    raise RuntimeError(
        "LOG_LEVEL is invalid."
    )
