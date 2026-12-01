import logging
import os

from logging.handlers import RotatingFileHandler
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent
LOG_DIR = BASE_DIR / "logs"
LOG_FILE = LOG_DIR / "app.log"


def setup_logging():

    logger = logging.getLogger("websocket_chat")

    log_level_name = os.getenv(
        "LOG_LEVEL",
        "INFO"
    ).upper()

    log_level = getattr(
        logging,
        log_level_name,
        None
    )

    if not isinstance(log_level, int):
        log_level = logging.INFO

    logger.setLevel(log_level)
    logger.propagate = False

    # فقط یک بار Handlerها ساخته و ثبت شوند
    if not logger.handlers:

        LOG_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        formatter = logging.Formatter(
            fmt=(
                "%(asctime)s | "
                "%(levelname)s | "
                "%(name)s | "
                "%(message)s"
            ),
            datefmt="%Y-%m-%d %H:%M:%S"
        )

        file_handler = RotatingFileHandler(
            LOG_FILE,
            maxBytes=5 * 1024 * 1024,
            backupCount=5,
            encoding="utf-8"
        )

        console_handler = logging.StreamHandler()

        file_handler.setFormatter(formatter)
        console_handler.setFormatter(formatter)

        logger.addHandler(file_handler)
        logger.addHandler(console_handler)

    return logger
