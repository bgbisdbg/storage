import hashlib
import json
import psycopg
import pandas as pd
import requests
import sys
import os
import time
from datetime import datetime, date, timedelta

sys.path.insert(0, '/opt/airflow')
sys.path.insert(0, '/opt/airflow/backend_parsing')

from backend_parsing.parser.parser_confg import Loade, SqlSripts, FlowParams
from airflow.providers.postgres.hooks.postgres import PostgresHook
from backend_parsing.kafka.kafka_conf import KafkaMetods
from backend_parsing.parser.pars_bonds import ParsTickerBonds


class Flow_metods():

    def __init__(self):
        self.sql = SqlSripts()
        self.flow_params = FlowParams()
        self.kafka = KafkaMetods()
        self.pars_bonds = ParsTickerBonds()

    def get_from_and_to_date(self, **context):
        """
        По умолчанию from_date=None — Parser сам берёт для каждого тикера
        его последнюю загруженную дату (или DEFAULT_FROM_DATE для новых тикеров).

        Разовая дозагрузка: запустить DAG с conf {"from_date": "2022-01-01"}
        (необязательно "to_date": "YYYY-MM-DD", по умолчанию сегодня).
        """
        dag_run = context.get('dag_run')
        conf = (dag_run.conf if dag_run and dag_run.conf else {}) or {}

        from_date = conf.get('from_date')
        to_date = conf.get('to_date') or date.today().strftime('%Y-%m-%d')

        for name, value in (('from_date', from_date), ('to_date', to_date)):
            if value:
                datetime.strptime(value, '%Y-%m-%d')  # падаем сразу, если формат неверный

        if from_date:
            print(f"Режим дозагрузки: все тикеры с {from_date} по {to_date}")
        else:
            print(f"Обычный режим: для каждого тикера с его последней даты по {to_date}")
        return from_date, to_date

    def check_db_connection(self):
        try:
            hook = PostgresHook(postgres_conn_id='postgres-db')
            conn = hook.get_conn()
            conn.rollback()
            print("✅ PostgreSQL подключен!")
            time.sleep(3)
            return "DB_OK"
        except Exception as e:
            print(f"❌ PostgreSQL ошибка: {e}")
            raise e

    def check_greenplum_connection(self):
        try:
            hook = PostgresHook(postgres_conn_id='greenplum')
            conn = hook.get_conn()
            conn.rollback()
            print("✅ PostgreSQL подключен!")
            time.sleep(3)
            return "DB_OK"
        except Exception as e:
            print(f"❌ PostgreSQL ошибка: {e}")
            raise e

    def check_kafka_connection(self):
        try:
            producer = self.kafka.get_producer()
            producer.close()
            return 'kafka_connection✅'
        except Exception as e:
            return print(f"❌ Ошибка подключения к Kafka: {e}")

    def start_load(self, from_date, to_date=None, **context):
        dag_id = context['dag'].dag_id
        print(f" === НАЧАЛО ВЫПОЛНЕНИЯ DAG: {dag_id} ===")
        print(f"Дата выполнения: {context['execution_date']}")
        print(f"Попытка: {context.get('try_number', 1)}")

        try:
            delta = Loade()
            print(f"✅ Объект Loade создан, начинаю загрузку...")

            inserted_count = delta.load_delta(dag_id, from_date, to_date)
            print(f" ВСЕГО ВСТАВЛЕНО СТРОК: {inserted_count}")
            print(f"✅ === DAG {dag_id} УСПЕШНО ВЫПОЛНЕН ===")
            return inserted_count
        except Exception as e:
            print(f"❌ === ОШИБКА В DAG {dag_id} ===")
            print(f"❌ Тип ошибки: {type(e).__name__}")
            print(f"❌ Сообщение: {e}")
            raise

    def end_task(self, **context):
        dag_id = context['dag'].dag_id
        print(f"✅ === ЗАВЕРШЕНИЕ DAG: {dag_id} ===")
        print(f"Время завершения: {datetime.now()}")
        time.sleep(3)
        print("✅ Все задачи выполнены успешно!")

    def load_ticker_bonds(self):
        tiker_bonds = self.pars_bonds.run()
        return tiker_bonds
