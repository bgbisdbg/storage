import hashlib
import json
import psycopg
import pandas as pd
import requests
from datetime import date, timedelta
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError
from datetime import datetime
from backend_parsing.parser.parser_confg import SqlSripts, FlowParams

# Параметры подключения к PostgreSQL
conn_params = {
    "dbname": "airflow",
    "user": "airflow",
    "password": "airflow",
    "host": "postgres",  # ✅ имя сервиса из docker-compose
    "port": 5432
}

# ❌ УДАЛИТЬ эти строки: заменить на подключение из айрфлоу
conn = psycopg.connect(**conn_params)


class KafkaMetods():

    def __init__(self):
        self.sql = SqlSripts()
        self.flow_params = FlowParams()

    def get_producer(self):
        """Создаём Producer каждый раз при вызове"""
        return KafkaProducer(
            bootstrap_servers=['kafka:9092'],
            acks='all',
            retries=3,
            request_timeout_ms=30000,
            connections_max_idle_ms=60000,
            max_in_flight_requests_per_connection=1,
            compression_type='gzip'
        )

    def get_consumer(self, topic_name, group_id):
        """Создаём консьюмера с правильными настройками"""
        return KafkaConsumer(
            topic_name,
            bootstrap_servers=['kafka:9092'],
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            group_id=group_id,
            consumer_timeout_ms=5000,  # Пиздец важный параметр без него он будет читать данные без остановки
            value_deserializer=lambda v: json.loads(v.decode('utf-8'))
        )

    def get_data_bd(self, **context):
        """Получение данных из базы данных"""
        dag_id = context['dag'].dag_id
        column, table_name, target_table, first_key = self.flow_params.flow_column(dag_id)

        query = f'select * from rdv.{target_table}'

        result = pd.read_sql(query, conn)
        return result

    def post_data_kafka(self, result, topic_name):
        """Отправка данных в Kafka"""
        # Если пришёл словарь с "columns" и "data"
        if isinstance(result, dict) and 'columns' in result and 'data' in result:
            if len(result['data']) == 0:
                print("⚠️ Нет данных для отправки в Kafka (пустой список)")
                return 0
            df = pd.DataFrame(result['data'], columns=result['columns'])
        elif isinstance(result, list):
            if len(result) == 0:
                print("⚠️ Нет данных для отправки в Kafka (пустой список)")
                return 0
            df = pd.DataFrame(result)
        elif hasattr(result, 'empty'):  # pandas.DataFrame
            if result.empty:
                print("⚠️ Нет данных для отправки в Kafka")
                return 0
            df = result
        else:
            print("⚠️ Неизвестный тип данных для отправки в Kafka")
            return 0

        # ✅ Заменяем NaN на None перед отправкой
        df = df.where(pd.notna(df), None)

        producer = None
        try:
            producer = self.get_producer()
            print(f"🚀 Отправляю {len(df)} записей в {topic_name}")
            sent = 0

            for index, row in df.iterrows():
                json_data = row.to_json()
                future = producer.send(topic_name, json_data.encode('utf-8'))

                try:
                    metadata = future.get(timeout=10)
                    sent += 1

                    if sent % 5000 == 0:
                        print(f"✅ {sent}/{len(df)} отправлено (offset={metadata.offset})")

                except KafkaError as e:
                    print(f"❌ Ошибка строки {index}: {e}")
                    raise

            producer.flush()
            print(f"🎉 ИТОГО: {sent} записей в {topic_name}!")
            return sent

        except Exception as e:
            print(f"❌ Критическая ошибка при отправке в Kafka: {e}")
            raise

        finally:
            if producer:
                producer.close()
                print("🔌 Producer закрыт")

    def chek_delte(self, topic_name, group_id, **context):
        dag_id = context['dag'].dag_id
        column, table_name, target_table, first_key = self.flow_params.flow_column(dag_id)

        consumer = self.get_consumer(topic_name, group_id)

        if dag_id == 'wf_loading_dividends_kafka_dag':
            time_column = 'registryclosedate'
        else:
            time_column = 'tradedate'

        query = f"select max({time_column}) from rdv.{target_table}"

        result = self.sql.to_perform(query)
        max_date = result[0][0]
        last_tradedate = max_date.strftime("%Y-%m-%d")

        dt = datetime.combine(max_date, datetime.min.time())  # 00:00:00
        max_timestamp_ms_db = int(dt.timestamp() * 1000)  # 1748995200000 (пример)

        max_tradedate_kafka = None

        for msg in consumer:
            row = msg.value
            tradedate = row[time_column]
            if max_tradedate_kafka is None or tradedate > max_tradedate_kafka:
                max_tradedate_kafka = tradedate

        if max_tradedate_kafka is None:
            date_db = last_tradedate
            date_kafka = '1999-01-01'
        else:
            date_db = datetime.fromtimestamp(max_timestamp_ms_db / 1000).date()
            date_kafka = datetime.fromtimestamp(max_tradedate_kafka / 1000).date()

        print("Дата БД:", date_db)  # datetime.date(2026, 5, 28)
        print("Дата Кафки:", date_kafka)  # datetime.date(2026, 5, 25)

        query_2 = f"""
            select *
            from rdv.{target_table}
            where {time_column} between '{date_kafka}' and '{date_db}'
        """

        all_rows = self.sql.to_perform(query_2)
        common_cols = self.sql.sql_select_all_colum(target_table)

        if len(all_rows) == 0:
            print('Нет данных для вставки')
            return None
        else:
            json_data = {
                "columns": common_cols,
                "data": all_rows
            }
            print(f'count_delta_row = {len(all_rows)}')
            return json_data

    def get_joined_tickers_bonds(self, **context):
        """Получает объединенные данные тикеров и облигаций"""
        query = """
        SELECT 
            t.tickers_name,
            t.long_name AS ticker_long_name,
            tb.tickers_bonds as isin,
            tb.long_name AS bonds_long_name
        FROM rdv.tickers_bonds tb
        LEFT JOIN rdv.tickers t 
            ON tb.long_name LIKE '%' || t.long_name || '%'
        ORDER BY tb.tickers_id
        """

        # Получаем данные через ваш SqlSripts
        result = self.sql.to_perform(query)

        # Получаем названия колонок
        columns = ['tickers_name', 'ticker_long_name', 'tickers_bonds', 'bonds_long_name']

        if len(result) == 0:
            print('⚠️ Нет данных для отправки в Kafka')
            return None

        # Форматируем в нужный для post_data_kafka вид
        json_data = {
            "columns": columns,
            "data": result
        }

        print(f'✅ Получено {len(result)} записей для отправки в Kafka')
        return json_data