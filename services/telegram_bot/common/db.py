import psycopg

from common.config import GP


def fetch(sql, params=None):
    """Возвращает (названия колонок, строки). Соединение на каждый запрос: бот делает их редко."""
    with psycopg.connect(**GP, connect_timeout=10) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d.name for d in cur.description]
        return cols, cur.fetchall()
