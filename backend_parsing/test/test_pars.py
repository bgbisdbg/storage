import hashlib
import json

import psycopg
import pandas as pd
import requests
from datetime import date, timedelta

#
# from airflow.providers.postgres.hooks.postgres import PostgresHook
from backend_parsing.parser.norm_request import MyRequest

urls = {
    'wf_loading_stocks_kafka_dag': "https://iss.moex.com/iss/history/engines/stock/markets/shares/boards/TQBR/securities/{ticker}.json?iss.meta=off&from={from_date}&till={to_date}",
    'wf_loading_dividends_kafka_dag': "https://iss.moex.com/iss/securities/{ticker}/dividends.json?iss.meta=off&from={from_date}",
    'wf_loading_bonds_kafka_dag': "https://iss.moex.com/iss/history/engines/stock/markets/bonds/securities/{ticker}.json?iss.meta=off&from={from_date}&till={to_date}"
}

# Для отладки
conn_params = {
    "dbname": "airflow",
    "user": "airflow",
    "password": "airflow",
    "host": "localhost",
    "port": 5434
}

# Создаем соединение
conn = psycopg.connect(**conn_params)


class Pandas_operator():

    def get_filtered_data_pandas(self, target_columns, moex_columns, moex_data):
        moex_columns_upper = [col.upper() for col in moex_columns]
        target_columns_upper = [col.upper() for col in target_columns]

        df = pd.DataFrame(moex_data, columns=moex_columns_upper)

        common_cols = [col for col in target_columns_upper if col in df.columns]
        df_filtered = df[common_cols].astype(object).where(pd.notna(df[common_cols]), None)

        return common_cols, df_filtered.values.tolist()


class SqlSripts():
    #
    # def __init__(self):
    #     self.hook = PostgresHook(postgres_conn_id='postgres-db')
    #
    # def get_connection(self):
    #     return self.hook.get_conn()

    def to_perform(self, query, rows=None, only_first_column=False):
        global conn  # Для отладки
        try:
            with conn.cursor() as cur:
                if rows is not None and len(rows) > 0:
                    cur.executemany(query, rows)
                    inserted = cur.rowcount
                    conn.commit()
                    return inserted
                elif rows is not None and len(rows) == 0:
                    print("Нет данных для вставки")
                    return 0
                else:
                    cur.execute(query)
                    result = cur.fetchall()
                    if only_first_column:
                        result_list = [row[0] for row in result]
                    else:
                        result_list = [row for row in result]
                    conn.commit()
                    return result_list
        except Exception as e:
            conn.rollback()
            print(f"Ошибка: {e}")
            return None

    def sql_select_target_colum(self, column, table_name):

        query = f"SELECT {column} FROM rdv.{table_name}"
        result = self.to_perform(query, only_first_column=True)
        return result

    def sql_select_all_colum(self, target_table, scheme=None):
        if scheme is None:
            scheme = "'rdv'"
        else:
            scheme
        query = f"""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = {scheme}
                AND table_name = '{target_table}'
                ORDER BY ordinal_position
            """
        result = self.to_perform(query, only_first_column=True)
        return result

    def check_double(self):
        query = 'SELECT src_rk FROM rdv.src;'
        return self.to_perform(query)

    def inser_data(self, json_data=None, columns=None, key=None, table_name=None):
        if json_data is not None:
            columns_list = json_data['columns']
            rows = json_data['data']

            columns_str = ', '.join([f'"{col.lower()}"' for col in columns_list])
            placeholders = ', '.join(['%s'] * len(columns_list))

            query = f"INSERT INTO rdv.{table_name} ({columns_str}) VALUES ({placeholders}) ON CONFLICT DO NOTHING"
            return self.to_perform(query, rows)
        elif json_data is None and columns[0] == 'SRC_RK':
            rows = [(k,) for k in key]
            columns_str = columns[0].lower()
            placeholders = ', '.join(['%s'])

            query = f"INSERT INTO rdv.{table_name} ({columns_str}) VALUES ({placeholders}) ON CONFLICT DO NOTHING"

            return self.to_perform(query, rows)


class FlowParams():

    def flow_column(self, flow_name):
        if flow_name == 'wf_loading_stocks_kafka_dag':  # Поток для цен
            column = 'tickers_name'
            table_name = 'tickers'
            target_table = 'stocks'
            first_key = 'history'
            return column, table_name, target_table, first_key
        elif flow_name == 'wf_loading_dividends_kafka_dag':  # Поток для дивидендов
            column = 'tickers_name'
            table_name = 'tickers'
            target_table = 'dividends'
            first_key = 'dividends'
            return column, table_name, target_table, first_key
        elif flow_name == 'wf_loading_bonds_kafka_dag':  # Поток по облигациям
            column = 'tickers_bonds'
            table_name = 'tickers_bonds'
            target_table = 'bonds'
            first_key = 'history'
            return column, table_name, target_table, first_key
        elif flow_name == 'wf_loading_tickers_bonds':  # Поток для тикеров облицгаций
            column = 'tickers_bonds'
            table_name = 'tickers_bonds'
            target_table = 'tickers_bonds'
            first_key = 'history'
            return column, table_name, target_table, first_key


class Parser:

    def __init__(self):
        self.sql = SqlSripts()
        self.flow_params = FlowParams()
        self.pand_operator = Pandas_operator()
        self.request_client = MyRequest()

    def get_data(self, conf, from_date=None, to_date=None):
        column, table_name, target_table, first_key = self.flow_params.flow_column(conf)

        ticker_list = self.sql.sql_select_target_colum(column, table_name)
        target_colums = self.sql.sql_select_all_colum(target_table)

        url_template = urls[conf]
        all_rows = []
        common_cols = None

        for ticker in ticker_list:
            url = url_template.format(
                ticker=ticker,
                from_date=from_date,
                to_date=to_date
            )

            data = self.request_client.get_json(url)

            moex_columns = data[first_key]['columns']
            moex_data = data[first_key]['data']

            common_cols, filtered_rows = self.pand_operator.get_filtered_data_pandas(
                target_colums, moex_columns, moex_data
            )

            all_rows.extend(filtered_rows)

        common_cols, all_rows = self.insetr_key_storage(common_cols, all_rows)

        json_data = {
            "columns": common_cols,
            "data": all_rows
        }

        return json_data, target_table

    def generate_src_rk(self, row):
        secid_idx = row[3] if len(row) > 3 else ''
        tradedate_idx = row[1] if len(row) > 1 else ''
        key = f"{secid_idx}_{tradedate_idx}"
        return hashlib.md5(key.encode()).hexdigest()[:16]

    def insetr_key_storage(self, common_cols, all_rows):
        existing_hashes = self.sql.check_double()
        new_rows = []
        key_list = []
        common_cols_with_hash = ['SRC_RK'] + common_cols

        for row in all_rows:
            key = self.generate_src_rk(row)
            if key not in existing_hashes:
                key_list.append(key)
                new_rows.append([key] + row)

        if key_list:
            self.sql.inser_data(columns=['SRC_RK'], key=key_list, table_name='src')

        return common_cols_with_hash, new_rows


class Loade():

    def __init__(self):
        self.sql = SqlSripts()
        self.delta = Parser()

    def load_delta(self, name_flow, from_date=None, to_date=None):
        json_data, target_table = self.delta.get_data(name_flow, from_date, to_date)
        inserted = self.sql.inser_data(json_data=json_data, table_name=target_table)
        return inserted


a = Loade()
a.load_delta('wf_loading_bonds_kafka_dag', '2026-07-20', '2026-07-24')
