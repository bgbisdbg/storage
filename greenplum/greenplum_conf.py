import pandas as pd
import hashlib
import json
from datetime import datetime, timedelta, date, timezone
import psycopg
import pandas as pd
import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook


# Для отладки
# conn_params = {
#     "dbname": "airflow",
#     "user": "airflow",
#     "password": "airflow",
#     "host": "localhost",
#     "port": 5435
# }
#
# # Создаем соединение
# conn = psycopg.connect(**conn_params)


# Колонки-даты: в сообщениях Kafka это ISO-строка (новый формат) или миллисекунды epoch (старый)
DATE_FIELDS = {
    'tradedate',
    'registryclosedate',
    'buybackdate',
    'lasttradedate',
    'offerdate',
    'matdate',
    'calloptiondate',
    'putoptiondate',
    'dateyieldfromissuer',
    'trade_session_date',
    'created_at',
}


def _to_date(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000, tz=timezone.utc).date()
    if isinstance(value, str):
        return date.fromisoformat(value[:10])
    return value


class Sql_gp():
    def __init__(self):
        self.hook = PostgresHook(postgres_conn_id='greenplum')

    def get_connection(self):
        return self.hook.get_conn()

    def executer(self, quey, rows):
        conn = self.get_connection()
        try:
            with conn.cursor() as cur:
                cur.executemany(quey, rows)
                inserted = cur.rowcount
                conn.commit()
                return inserted
        except Exception as e:
            conn.rollback()
            print(f"Ошибка: {e}")
            raise

    def select_all_colums(self, target_table, scheme=None):
        conn = self.get_connection()
        query = f"""
                            SELECT column_name
                            FROM information_schema.columns
                            WHERE table_schema = {scheme}
                            AND table_name = '{target_table}'
                            ORDER BY ordinal_position
                        """
        columns_df = pd.read_sql_query(query, conn)

        colums = columns_df['column_name'].tolist()

        return colums

    def insert(self, json_data, version_id, stg_table):
        columns = json_data['columns']
        rows = []
        columns_str = ', '.join(columns)
        placeholders = ', '.join(['%s'] * len(columns))

        for item in json_data["data"]:
            row = []
            for col in columns:
                if col == 'version_id':
                    # Для колонки version_id берем значение из параметра
                    value = version_id
                else:
                    value = item.get(col)
                    # Преобразуем timestamp в дату
                    if col in DATE_FIELDS:
                        value = _to_date(value)
                row.append(value)
            rows.append(tuple(row))

        sql = f"""
        INSERT INTO stg.{stg_table} ({columns_str}) 
        VALUES ({placeholders})
        """

        count_row = self.executer(sql, rows)
        return count_row

    def get_load_id(self, dag_id):
        conn = self.get_connection()
        query = f"""
            select max(version_id) as version_id
            from etl.dag_versions
            where dag_id = '{dag_id}'
        """
        max_version_id = pd.read_sql_query(query, conn)
        version_id = int(max_version_id.iloc[0]["version_id"]) + 1

        query_2 = """
            insert into etl.dag_versions (dag_id, version_id)
            values (%s, %s)
        """
        self.executer(query_2, [(dag_id, version_id)])

        return version_id
