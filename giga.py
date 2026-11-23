import psycopg

from gigachat import GigaChat



CLIENT_ID = '01a02d7c-fe5b-7c15-8c1a-6a67e3b5e1b7'
scope = 'GIGACHAT_API_PERS'

CLIENT_SECRET = 'MDFhMDJkN2MtZmU1Yi03YzE1LThjMWEtNmE2N2UzYjVlMWI3OmE3ZWJmNDA5LWM4MTQtNDIxZC1hMzIxLTlkZWIzMGEwYjI1NQ=='

conn_params = {
    "dbname": "airflow",
    "user": "airflow",
    "password": "airflow",
    "host": "localhost",
    "port": 5435
}

# Создаем соединение
conn = psycopg.connect(**conn_params)


query_2 = """
SELECT secid, close, round(return_1d::numeric, 4) AS ret_1d,
       round(rsi_14::numeric, 1) AS rsi, round(macd_hist::numeric, 4) AS macd_hist,
       round(dist_high_52w_pct::numeric, 1) AS dist_high_52w, above_sma200_flg
FROM bdm.v_stock_snapshot
WHERE liquid_flg
ORDER BY avg_value_20d DESC NULLS LAST
LIMIT 30
"""


target_table = 'stock_features'
scheme = "'idl'"


def select_data(query):
    with conn.cursor() as cur:
        cur.execute(query)
        rows = cur.fetchall()
        return rows


def select_colums(target_table, scheme):
    query = f"""
               SELECT column_name
               FROM information_schema.columns
               WHERE table_schema = {scheme}
               AND table_name = '{target_table}'
               ORDER BY ordinal_position
           """

    with conn.cursor() as cur:
        cur.execute(query)
        colums = cur.fetchall()
        return colums


row = select_data(query_2)
colums = select_colums(target_table, scheme)

json_data = {
    'colums':colums,
    'row': row
}

# print(json_data)

with GigaChat(
        base_url="https://api.giga.chat/v1",
        credentials=CLIENT_SECRET,
        verify_ssl_certs=False,
        model='GigaChat-3-Ultra',
        timeout=180,
              ) as client:
    response = client.chat.create(f'Ты самый крутой аналитик, в россии по российским акциям, я тебе даю данные а ты проанализируй и выдай мне прогнозы {json_data}')
    print(response.messages[0].content)




