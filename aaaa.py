from backend_parsing.test.test_pars import Sql_sripts
from kafka import KafkaConsumer
from datetime import datetime
import json



consumer = KafkaConsumer(
    'moex.stocks',
    bootstrap_servers=['localhost:19092'],
    auto_offset_reset='earliest',
    enable_auto_commit=False,
    consumer_timeout_ms=5000,
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

# a = []
# count = 0
# # Работает ! Но читает только новые сообщения
# for msg in consumer:
#     a.append(msg.value)
#     print(msg.value)
#     count = count + 1
#     if count == 38792 :
#         break
#     else:
#         print(count)
# consumer.close()
# print(a)


sql = Sql_sripts()
dag_id = 'wf'
if dag_id == 'wf_loading_dividends_kafka_dag':
    time_column = 'registryclosedate'
    target_table = 'dividends'
else:
    time_column = 'tradedate'
    target_table = 'stocks'

query = f"select max({time_column}) from rdv.{target_table}"

result = sql.to_perform(query)
max_date = result[0][0]
last_tradedate  = max_date.strftime("%Y-%m-%d")

dt = datetime.combine(max_date, datetime.min.time())  # 00:00:00
max_timestamp_ms_db  = int(dt.timestamp() * 1000)  # 1748995200000 (пример)

max_tradedate_kafka = None

for msg in consumer:
    row = msg.value
    tradedate = row['tradedate']
    if tradedate == tradedate:
        print(f'Нету данных для вставки {tradedate} = {max_timestamp_ms_db}')
        break
    elif max_tradedate_kafka is None or tradedate > max_tradedate_kafka:
        max_tradedate_kafka = tradedate

        if max_tradedate_kafka is None:
            date_db = last_tradedate
            date_kafka = '199-01-01'
        else:
            date_db = datetime.fromtimestamp(max_timestamp_ms_db / 1000).date()
            date_kafka = datetime.fromtimestamp(max_tradedate_kafka / 1000).date()

        print("max_tradedate в БД (ms):", max_timestamp_ms_db)
        print("max_tradedate в Кафке (ms):", max_tradedate_kafka)

        print("Дата БД:", date_db)           # datetime.date(2026, 5, 28)
        print("Дата Кафки:", date_kafka)     # datetime.date(2026, 5, 25)

        query_2 = f"""
            select *
            from rdv.{target_table}
            where {time_column} between '{date_kafka}' and '{date_db}'
        """

        all_rows = sql.to_perform(query_2)
        common_cols = sql.sql_select_all_colum(target_table)

        if len(all_rows) == 0:
            print('Нету данных для встваки')
        else:
            json_data = {
                "columns": common_cols,
                "data": all_rows
            }

        print(len(all_rows))

{
	"src_rk": "b9f49bcaacdfa0b8",
	"boardid": "TQBR",
	"secid": "SBER",
	"tradedate": 1641168000000,
	"open": 295.9,
	"high": 305.5,
	"low": 294.34,
	"close": 305.47,
	"volume": 50183170,
	"value": 15116470365.2999992371,
	"created_at": 1775541275873
}