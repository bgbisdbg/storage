import pandas as pd
import hashlib
import json
from datetime import datetime, timedelta, date, timezone
import psycopg
import pandas as pd
import requests
import base64
import urllib3
from gigachat import GigaChat
from gigachat.models import Chat, Messages, MessagesRole


CLIENT_ID = '01a02d7c-fe5b-7c15-8c1a-6a67e3b5e1b7'
scope = 'GIGACHAT_API_PERS'

CLIENT_SECRET = 'MDFhMDJkN2MtZmU1Yi03YzE1LThjMWEtNmE2N2UzYjVlMWI3OjZjZWU4YzQwLWMyNGItNGJiMy1iNWEyLTQ5MmY1ODBhMTE2MQ=='

conn_params = {
    "dbname": "airflow",
    "user": "airflow",
    "password": "airflow",
    "host": "localhost",
    "port": 5435
}

# Создаем соединение
conn = psycopg.connect(**conn_params)


query_2 = """select * 
from idl.stock_features sf
where sf.tradedate = (select max(tradedate) from idl.stock_features)"""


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

print(json_data)
# url = "https://ngw.devices.sberbank.ru:9443/api/v2/oauth"
#
# payload={
#   'scope': 'GIGACHAT_API_PERS'
# }
# headers = {
#   'Content-Type': 'application/x-www-form-urlencoded',
#   'Accept': 'application/json',
#   'RqUID': CLIENT_ID,
#   'Authorization': f'Basic {CLIENT_SECRET}'
# }
#
# response = requests.request("POST", url, headers=headers, data=payload, verify=False)
#
# print(response.text)

# [0].text)# {"access_token":"eyJjdHkiOiJqd3QiLCJlbmMiOiJBMjU2Q0JDLUhTNTEyIiwiYWxnIjoiUlNBLU9BRVAtMjU2In0.Wjvpy-fWfmR35kWAjeiMV1m2zwJ0rg9lkJnKHbo86wQ0o2vJDasx497JbVPX7jZu2OAhPGO-h6-gDzrRGJoso2vCKeBl_Jz_xO5BjLlwyTNZbJ-J886VX_RMY6--wZ7JcbnV5VINSD4M7g9XzJk6swd99DfFTZivQX7JO_nIFAypbUpGKUPkcq3bIGyNuhEpz1CpmfnxPK-Mdv3COIJlWrTwTVqLths9cImU8Aqp2DiBnSECAjbGRhdTdxwuUSndw0g-4FU020Vyy88LaYMRRve6N5Bmy4BgLAsBZnHMii3NfJKfTBjKHeYw5f0j1fOWMpiVPRJF1TIM7ScndGL9gQ.Ah8lSC1ISkXAfIJuaY7WKQ.F1KyQXBmggkcvnOqQs3noAeO-OOdudEZt1w-RZTG3EPTQoJiAHZPHWcxjIYIOqFUAGAsup_5Qh8Wyxu9QAcGn8Xv7WPWPs7uDLBeUJtjTrx7DVPXu_j_t5lv9MWy2ieG5LETbZYjRtEB5M2Haz5FwMZtpVWP84-ixKwbZHvcWkIvAucA9_iuhvzBtcQfPY_HcuAmu7F8Cjmyy-5a1XkvnyjHY3o5slGl65Z5-7mSN0fyNAbFK6rU_5Bijbee9PRNnITPQRSylXfnNX2XTrGjb12XieiPEMf8vHIMbspIjQDoO0wsDoDQBR_M4QLGAXT7vCEEnOIF9Pw6s0tLXWQqkQulHbDoDyXACk_wFHbpT0VC8z1KsORAn1bDzHJx0nyC1znnltq0gApJCmrb96i2eUDmQ0kuK5pxqQ2kPYufIpqCYzFkgO7y2EvYtCRpSKH7h_onqVkYSaJxN1t_AlgqbM1hs4FmjoHWApjzf74sLBCWXqoA0PbQh8qZf3K1k7efkydY_WCwFwoP-G5cxFAqRR5KIg6_YBF2dDjBkhwnorxYJqqbbbZR7vgO_LI-Zx70oelsUP0pkBpDGU5awLwD9eEW_8F3Fou92JoRVEVoFD9curhmHS1PyrhhDJE39pOqkmeZBQkuo_PfDhbhXmzyQHZzyAarFwOidp0MyWp10NBBr7oPbBTbEt60Fy_WUWO7YJHrekQj_4u_Ghe_BM0OiaqUNW0wQQb5pkDSL2w8Q3A.aMTgpwj0F9BU7aRbt5oLcmfcQpJLDeUOmJPGs6CljCc","expires_at":1787482096885}
#
# access_token = 'eyJjdHkiOiJqd3QiLCJlbmMiOiJBMjU2Q0JDLUhTNTEyIiwiYWxnIjoiUlNBLU9BRVAtMjU2In0.Wjvpy-fWfmR35kWAjeiMV1m2zwJ0rg9lkJnKHbo86wQ0o2vJDasx497JbVPX7jZu2OAhPGO-h6-gDzrRGJoso2vCKeBl_Jz_xO5BjLlwyTNZbJ-J886VX_RMY6--wZ7JcbnV5VINSD4M7g9XzJk6swd99DfFTZivQX7JO_nIFAypbUpGKUPkcq3bIGyNuhEpz1CpmfnxPK-Mdv3COIJlWrTwTVqLths9cImU8Aqp2DiBnSECAjbGRhdTdxwuUSndw0g-4FU020Vyy88LaYMRRve6N5Bmy4BgLAsBZnHMii3NfJKfTBjKHeYw5f0j1fOWMpiVPRJF1TIM7ScndGL9gQ.Ah8lSC1ISkXAfIJuaY7WKQ.F1KyQXBmggkcvnOqQs3noAeO-OOdudEZt1w-RZTG3EPTQoJiAHZPHWcxjIYIOqFUAGAsup_5Qh8Wyxu9QAcGn8Xv7WPWPs7uDLBeUJtjTrx7DVPXu_j_t5lv9MWy2ieG5LETbZYjRtEB5M2Haz5FwMZtpVWP84-ixKwbZHvcWkIvAucA9_iuhvzBtcQfPY_HcuAmu7F8Cjmyy-5a1XkvnyjHY3o5slGl65Z5-7mSN0fyNAbFK6rU_5Bijbee9PRNnITPQRSylXfnNX2XTrGjb12XieiPEMf8vHIMbspIjQDoO0wsDoDQBR_M4QLGAXT7vCEEnOIF9Pw6s0tLXWQqkQulHbDoDyXACk_wFHbpT0VC8z1KsORAn1bDzHJx0nyC1znnltq0gApJCmrb96i2eUDmQ0kuK5pxqQ2kPYufIpqCYzFkgO7y2EvYtCRpSKH7h_onqVkYSaJxN1t_AlgqbM1hs4FmjoHWApjzf74sLBCWXqoA0PbQh8qZf3K1k7efkydY_WCwFwoP-G5cxFAqRR5KIg6_YBF2dDjBkhwnorxYJqqbbbZR7vgO_LI-Zx70oelsUP0pkBpDGU5awLwD9eEW_8F3Fou92JoRVEVoFD9curhmHS1PyrhhDJE39pOqkmeZBQkuo_PfDhbhXmzyQHZzyAarFwOidp0MyWp10NBBr7oPbBTbEt60Fy_WUWO7YJHrekQj_4u_Ghe_BM0OiaqUNW0wQQb5pkDSL2w8Q3A.aMTgpwj0F9BU7aRbt5oLcmfcQpJLDeUOmJPGs6CljCc'
#
# url = "https://api.giga.chat/v1/models"
#
#
#
# with GigaChat(
#         base_url="https://api.giga.chat/v1",
#         credentials=CLIENT_SECRET,
#         verify_ssl_certs=False,
#         model='GigaChat-3-Ultra'
#               ) as client:
#     response = client.chat.create(f'Ты самый крутой аналитик, в россии по российским акциям, я тебе даю данные а ты проанализируй и выдай мне прогнозы {json_data}')
#     print(response.messages[0].content




