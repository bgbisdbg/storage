# import requests
# import pandas as pd
#
# import json
# import psycopg
# from datetime import datetime, timedelta
#
#
#
# conn_params = {
#     "dbname": "postgres",
#     "user": "postgres",
#     "password": "postgres",
#     "host": "localhost"
# }
#
# # Автозакрытие соединения
# with psycopg.connect(**conn_params) as conn:
#     with conn.cursor() as cur:
#         cur.execute("SELECT * FROM rdv.prices_raw")
#         result = cur.fetchone()
#         print(result)
#     conn.commit()
#
# df = pd.read_sql("SELECT * FROM history", psycopg.connect(**conn_params))
# print(df)
#
# # # Подключение к PostgreSQL
# # try:
# #     # Исправлено: connect, а не cursir
# #     with psycopg.connect(**conn_params) as conn:
# #         # Исправлено: cursor, а не cursir
# #         with conn.cursor() as cur:
# #             # Простой запрос для проверки
# #             cur.execute("SELECT 1")
# #             result = cur.fetchone()
# #             print(f"Подключение успешно! Результат теста: {result}")
# #             # conn закроется автоматически при выходе из with
# # except Exception as e:
# #     print(f"Ошибка подключения: {e}")
# #
# import hashlib
# import json
#
# import psycopg
# import pandas as pd
# import requests
# from datetime import date, timedelta
# from airflow.providers.postgres.hooks.postgres import PostgresHook
#
#
#
# urls = {
#     'wf_prices_raw_dag': "https://iss.moex.com/iss/history/engines/stock/markets/shares/boards/TQBR/securities/{ticker}.json?iss.meta=off&from={from_date}",
#     'wf_dividends_dag': "https://iss.moex.com/iss/securities/{ticker}/dividends.json?iss.meta=off&from={from_date}",
#     'f3': "https://iss.moex.com/iss/securities/{ticker}/coupons.json?iss.meta=off&from={from_date}"
# }
#
#
# class Pandas_operator():
#
#     def get_filtered_data_pandas(self, target_colums, moex_columns, moex_data):
#         moex_columns_upper = [col.upper() for col in moex_columns]
#
#         # Нормализуем target_colums в UPPER регистр
#         target_colums_upper = [col.upper() for col in target_colums]
#
#         df = pd.DataFrame(moex_data, columns=moex_columns_upper)
#         # Общие колонки
#         common_cols = [col for col in df.columns if col in target_colums_upper]
#
#         # Фильтруем
#         df_filtered = df[common_cols]
#
#         # ✅ Возвращаем СПИСОК СТРОК
#         return common_cols, df_filtered.values.tolist()
#
#
# class Sql_sripts():
#
#     def __init__(self):
#         self.hook = PostgresHook(postgres_conn_id='postgres-db')
#
#     def get_connection(self):
#         return self.hook.get_conn()
#
#     def to_perform(self, query, rows=None):
#         conn = self.get_connection()
#         try:
#             with conn.cursor() as cur:
#                 if rows is not None and len(rows) > 0:
#                     cur.executemany(query, rows)
#                     inserted = cur.rowcount
#                     conn.commit()
#                     return inserted
#                 elif rows is not None and len(rows) == 0:
#                     print("Нет данных для вставки")
#                     return 0
#                 else:
#                     cur.execute(query)
#                     result = cur.fetchall()
#                     result_list = [row[0] for row in result]
#                     conn.commit()
#                     return result_list
#         except Exception as e:
#             conn.rollback()
#             print(f"Ошибка: {e}")
#             return None
#
#
#     def sql_select_target_colum(self, column, table_name):
#
#         query = f"SELECT {column} FROM rdv.{table_name}"
#         result = self.to_perform(query)
#         return result
#
#     def sql_select_all_colum(self, target_table):
#         query = f"""
#             SELECT column_name
#             FROM information_schema.columns
#             WHERE table_schema = 'rdv'
#             AND table_name = '{target_table}'
#             ORDER BY ordinal_position
#         """
#         result = self.to_perform(query)
#         return result
#
#     def chek_duble(self):
#
#         query = f'SELECT src_rk FROM rdv.src'
#
#         return query
#
#
#     def inser_data(self, json_data=None, columns=None, key=None, table_name=None):
#         if json_data is not None:
#             columns_list = json_data['columns']
#             rows = json_data['data']
#
#             columns_str = ', '.join([f'"{col.lower()}"' for col in columns_list])
#             placeholders = ', '.join(['%s'] * len(columns_list))
#
#             query = f"INSERT INTO rdv.{table_name} ({columns_str}) VALUES ({placeholders}) ON CONFLICT DO NOTHING"
#             self.to_perform(query, rows)
#         elif json_data is None and columns[0] == 'SRC_RK':
#             rows = [(k,) for k in key]
#             columns_str = columns[0].lower()
#             placeholders = ', '.join(['%s'])
#
#             query = f"INSERT INTO rdv.{table_name} ({columns_str}) VALUES ({placeholders}) ON CONFLICT DO NOTHING"
#
#             self.to_perform(query, rows)
#
#
# class Flow_params():
#
#     def flow_column(self, flow_name):
#         if flow_name == 'wf_prices_raw_dag':  # Поток для цен
#             column = 'tickers_name'
#             table_name = 'tickers'
#             target_table = 'prices_raw'
#             first_key = 'history'
#             return column, table_name, target_table, first_key
#         elif flow_name == 'wf_dividends_dag':  # Поток для дивидендов
#             column = 'tickers_name'
#             table_name = 'tickers'
#             target_table = 'dividends'
#             first_key = 'dividends'
#             return column, table_name, target_table, first_key
#         elif flow_name == 'f3':  # Поток по облигациям
#             column = 'tickers_name'
#             table_name = 'tickers'
#             target_table = 'bonds'
#             first_key = 'description'
#             return column, table_name, target_table, first_key
#
#
# class Parser:
#
#     def __init__(self):
#         self.sql = Sql_sripts()
#         self.flow_params = Flow_params()
#         self.pand_operator = Pandas_operator()
#
#     def get_data(self, conf, from_date):
#         column, table_name, target_table, first_key = self.flow_params.flow_column(conf)
#
#         ticker_list = self.sql.sql_select_target_colum(column, table_name)
#
#         target_colums = self.sql.sql_select_all_colum(target_table)
#
#         url_template = urls[conf]
#         all_rows = []
#         common_cols = None
#
#         for ticker in ticker_list:
#             url = url_template.format(ticker=ticker, from_date=from_date)
#             data = requests.get(url).json()
#
#             moex_columns = data[first_key]['columns']
#             moex_data = data[first_key]['data']
#             common_cols, filtered_rows = self.pand_operator.get_filtered_data_pandas(
#                 target_colums, moex_columns, moex_data
#             )
#
#             all_rows.extend(filtered_rows)
#
#         common_cols, all_rows = self.insetr_key_storage(common_cols, all_rows)
#         # Формируем JSON структуру
#         json_data = {
#             "columns": common_cols,
#             "data": all_rows
#         }
#
#         return json_data, target_table
#
#     def generate_src_rk(self, filtered_rows):
#         key = f"moex_{filtered_rows}"
#         return hashlib.md5(key.encode()).hexdigest()[:16]
#
#     def insetr_key_storage(self, common_cols, all_rows):
#         existing_hashes = set(self.sql.to_perform(self.sql.chek_duble()))
#         new_rows = []
#         key_list = []
#         common_cols_with_hash = ['SRC_RK'] + common_cols
#
#         for row in all_rows:
#             key = self.generate_src_rk(row)
#
#             # Вставляем только если хэша еще нет
#             if key not in existing_hashes:
#                 key_list.append(key)
#                 new_rows.append([key] + row)
#
#         # Вставляем только новые хэши
#         if key_list:
#             self.sql.inser_data(columns=common_cols_with_hash, key=key_list, table_name='src')
#
#         return common_cols_with_hash, new_rows
#
#
# class Loade():
#
#     def __init__(self):
#         self.sql = Sql_sripts()
#         self.delta = Parser()
#
#     def load_delta(self, name_flow, from_date):
#         json_data, target_table = self.delta.get_data(name_flow, from_date)
#         inserted = self.sql.inser_data(json_data=json_data, table_name=target_table)
#         return inserted
#
