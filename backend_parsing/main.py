import os

import psycopg

# Секреты берутся из переменных окружения (см. .env.example)
CLIENT_ID = os.getenv("GIGACHAT_CLIENT_ID")
CLIENT_SECRET = os.getenv("GIGACHAT_CLIENT_SECRET")
SCOPE = os.getenv("GIGACHAT_SCOPE", "GIGACHAT_API_PERS")

conn_params = {
    "dbname": os.getenv("PG_DBNAME", "airflow"),
    "user": os.getenv("PG_USER"),
    "password": os.getenv("PG_PASSWORD"),
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", "5435")),
}

conn = psycopg.connect(**conn_params)

query_2 = """select *
from idl.stock_features sf
where sf.tradedate = (select max(tradedate) from idl.stock_features)"""

target_table = "stock_features"
scheme = "idl"


def select_data(query, params=None):
    with conn.cursor() as cur:
        cur.execute(query, params)
        return cur.fetchall()


def select_colums(target_table, scheme):
    query = """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
        ORDER BY ordinal_position
    """
    with conn.cursor() as cur:
        cur.execute(query, (scheme, target_table))
        return cur.fetchall()


if __name__ == "__main__":
    row = select_data(query_2)
    colums = select_colums(target_table, scheme)

    json_data = {
        "colums": colums,
        "row": row,
    }
    print(json_data)

    # Пример вызова GigaChat (раскомментируй, когда понадобится):
    # from gigachat import GigaChat
    # with GigaChat(
    #         base_url="https://api.giga.chat/v1",
    #         credentials=CLIENT_SECRET,
    #         scope=SCOPE,
    #         verify_ssl_certs=False,
    #         model="GigaChat-3-Ultra",
    # ) as client:
    #     response = client.chat(f"Проанализируй данные и дай прогноз: {json_data}")
    #     print(response.choices[0].message.content)
