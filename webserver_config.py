# import sys
# import os
#
# # Добавляем пути ДО ВСЕХ импортов (в самом начале файла)
# sys.path.insert(0, '/opt/airflow')
# sys.path.insert(0, '/opt/airflow/backend_parsing')
#
# # Теперь импортируем все остальное
# from datetime import datetime, timedelta, date
# import time
# from airflow import DAG
# from airflow.operators.python import PythonOperator
# from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
# from airflow.providers.postgres.hooks.postgres import PostgresHook
#
# # Импорты ваших модулей
# from backend_parsing.parser.parser_confg import Loade
# from dags.start_bd_dag import check_db_connection
#
# default_args = {
#     'owner': 'test_user',
#     'depends_on_past': False,
#     'email_on_failure': False,
#     'email_on_retry': False,
#     'retries': 1,
#     'retry_delay': timedelta(seconds=30),
# }
#
#
# def go_load(**context):
#     dag_id = context['dag'].dag_id
#     print(f" === НАЧАЛО ВЫПОЛНЕНИЯ DAG: {dag_id} ===")
#     print(f"Дата выполнения: {context['execution_date']}")
#     print(f"Попытка: {context.get('try_number', 1)}")
#
#     start_date = date(2023, 11, 30)
#     end_date = date.today()
#
#     try:
#         delta = Loade()
#         print(f"✅ Объект Loade создан, начинаю загрузку...")
#         while start_date <= end_date:
#             print(start_date)
#             delta.load_delta(dag_id, start_date)
#             print(delta.load_delta(dag_id, start_date))
#             start_date += timedelta(days=1)
#
#         print(f"✅ === DAG {dag_id} УСПЕШНО ВЫПОЛНЕН ===")
#
#     except Exception as e:
#         print(f"❌ === ОШИБКА В DAG {dag_id} ===")
#         print(f"❌ Тип ошибки: {type(e).__name__}")
#         print(f"❌ Сообщение: {e}")
#         raise
#
#
# def end_task(**context):
#     dag_id = context['dag'].dag_id
#     print(f"✅ === ЗАВЕРШЕНИЕ DAG: {dag_id} ===")
#     print(f"Время завершения: {datetime.now()}")
#     time.sleep(3)
#     print("✅ Все задачи выполнены успешно!")
#
#
# with DAG(
#         dag_id='wf_prices_raw_dag',
#         default_args=default_args,
#         description='Ежедневный сбор цен MOEX',
#         start_date=datetime(2026, 4, 6),
#         schedule='@daily',
#         catchup=False,
#         max_active_runs=1,
#         tags=['moex', 'prices_raw'],
# ) as dag:
#
#     start_run_dag = PythonOperator(
#         task_id='start_dag',
#         python_callable=check_db_connection
#     )
#
#     load_delta = PythonOperator(
#         task_id='load_delta',
#         python_callable=go_load,
#         provide_context=True
#     )
#
#     end_run_dag = PythonOperator(
#         task_id='end_run_dag',
#         python_callable=lambda: time.sleep(3)
#     )
#
#     start_run_dag >> load_delta >> end_run_dag
