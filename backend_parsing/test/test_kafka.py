import hashlib
import json
import psycopg
import pandas as pd
import requests
from datetime import date, timedelta
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError

# Для отладки
from backend_parsing.test.test_pars import Sql_sripts, Flow_params

# Параметры подключения к PostgreSQL
conn_params = {
    "dbname": "airflow",
    "user": "airflow",
    "password": "airflow",
    "host": "localhost",  # ✅ имя сервиса из docker-compose
    "port": 5434
}

# ❌ УДАЛИТЬ эти строки:
conn = psycopg.connect(**conn_params)


class Kafka_metods():

    def __init__(self):
        self.sql = Sql_sripts()
        self.flow_params = Flow_params()

    def get_producer(self):
        """Создаём Producer каждый раз при вызове"""
        return KafkaProducer(
            bootstrap_servers=['localhost:9092'],  # если в конетейнере kafka:9092 а если для отладки то localhost:9092
            acks='all',
            retries=3,
            request_timeout_ms=30000,
            connections_max_idle_ms=60000,
            max_in_flight_requests_per_connection=1,
            compression_type='gzip'
        )

    def get_consumer(self, group_id: str = 'my_consumer_group'):
        """Создаём консьюмера с правильными настройками"""
        return KafkaConsumer(
            bootstrap_servers=['localhost:9092'],
            group_id=group_id,  # ✅ Важно для сохранения offset
            enable_auto_commit=True,  # ✅ Авто-коммит для простоты
            auto_offset_reset='earliest',  # ✅ Читать с начала, если нет offset
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            max_poll_records=500,  # Сколько записей читать за раз
            max_poll_interval_ms=300000  # 5 минут между poll
        )


    def get_data_bd(self):
        """Получение данных из базы данных"""
        dag_id = 'wf_loading_stocks_dag'
        column, table_name, target_table, first_key = self.flow_params.flow_column(dag_id)

        query = f'select * from rdv.{target_table}'

        result = pd.read_sql(query, conn)
        return result

    def post_data_kafka(self, result, topic_name):
        """Отправка данных в Kafka"""
        if result is None or result.empty:
            print("⚠️ Нет данных для отправки в Kafka")
            return 0

        producer = None
        try:
            producer = self.get_producer()
            print(f"🚀 Отправляю {len(result)} записей в moex.stocks")
            sent = 0

            for index, row in result.iterrows():
                # Конвертируем строку в JSON
                json_data = row.to_json()

                # Отправляем в топик
                future = producer.send(topic_name, json_data.encode('utf-8'))

                try:
                    # Ждём подтверждения с таймаутом
                    metadata = future.get(timeout=10)
                    sent += 1

                    if sent % 5000 == 0:
                        print(f"✅ {sent}/{len(result)} отправлено (offset={metadata.offset})")

                except KafkaError as e:
                    print(f"❌ Ошибка строки {index}: {e}")
                    raise

            # Принудительно отправляем все буферизованные сообщения
            producer.flush()
            print(f"🎉 ИТОГО: {sent} записей в moex.stocks!")
            return sent

        except Exception as e:
            print(f"❌ Критическая ошибка при отправке в Kafka: {e}")
            raise

        finally:
            # Важно: закрываем producer
            if producer:
                producer.close()
                print("🔌 Producer закрыт")

    def chek_delte(self):
        pass


km = Kafka_metods()
consumer = km.get_consumer()





