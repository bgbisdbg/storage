from datetime import datetime, timedelta, date
from airflow import DAG
from airflow.operators.python import PythonOperator
from flow_conf import Flow_metods

default_args = {
    'owner': 'test_user',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=30),
}

flow_methods = Flow_metods()


def check_db():
    return flow_methods.check_db_connection()


def load_data(**context):
    from_date = flow_methods.get_from_and_to_date(**context)
    return flow_methods.start_load(from_date, **context)


def end_task(**context):
    return flow_methods.end_task(**context)


with DAG(
        dag_id='wf_loading_dividends_dag',
        default_args=default_args,
        description='Еженедельный сбор дивидендов MOEX',
        start_date=datetime(2026, 4, 6),
        schedule='0 23 * * 0',  # Каждое воскресенье в 23:00
        catchup=False,
        max_active_runs=1,
        tags=['moex', 'dividends'],
) as dag:
    start_run_dag = PythonOperator(
        task_id='start_dag',
        python_callable=check_db
    )

    load_delta = PythonOperator(
        task_id='load_delta',
        python_callable=load_data,
        provide_context=True
    )

    end_run_dag = PythonOperator(
        task_id='end_run_dag',
        python_callable=end_task
    )

    start_run_dag >> load_delta >> end_run_dag
