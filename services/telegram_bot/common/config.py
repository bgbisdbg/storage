import os

from dotenv import load_dotenv

load_dotenv()


def env(name, default=""):
    """Пустая строка в .env считается незаданной."""
    return os.environ.get(name, "").strip() or default


def owner_ids():
    raw = env("TELEGRAM_OWNER_IDS")
    return {int(x) for x in raw.replace(" ", "").split(",") if x}


GP = {
    "host": env("GP_HOST", "greenplum"),
    "port": int(env("GP_PORT", "5432")),
    "dbname": env("GP_DB", "airflow"),
    "user": env("GP_USER", "airflow"),
    "password": env("GP_PASSWORD", "airflow"),
}
