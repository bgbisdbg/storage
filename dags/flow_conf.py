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

from backend_parsing.parser.parser_confg import Loade, Sql_sripts, Flow_params
from airflow.providers.postgres.hooks.postgres import PostgresHook
from backend_parsing.kafka.kafka_conf import Kafka_metods

class Flow_metods():

    def __init__(self):
        self.sql = Sql_sripts()
        self.flow_params = Flow_params()
        self.kafka = Kafka_metods()

    def get_from_and_to_date(self, **context):
        dag_id = context['dag'].dag_id

        column, table_name, target_table, first_key = self.flow_params.flow_column(dag_id)

        if dag_id == 'wf_loading_dividends_kafka_dag':
            time_column = 'registryclosedate'
        else:
            time_column = 'tradedate'

        query = f"""
            SELECT MAX({time_column})
            FROM rdv.{target_table}
        """

        result = self.sql.to_perform(query, only_first_column=True)

        max_date = result[0]

        from_date = max_date.strftime('%Y-%m-%d')

        if from_date is None:
            from_date = (date.today() - timedelta(days=30)).strftime('%Y-%m-%d')
        else:
            from_date

        to_date = date.today().strftime('%Y-%m-%d')

        print(f"from_date: {from_date}, to_date: {to_date}")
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