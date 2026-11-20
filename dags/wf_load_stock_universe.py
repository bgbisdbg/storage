from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from backend_parsing.parser.pars_stocks import ParsStockTickers, DEFAULT_BOARDS

default_args = {
    'owner': 'test_user',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=30),
}


def load_universe(**context):
    """Ручной запуск. conf (необязательно): {"boards": ["TQBR", "TQTF"], "dry_run": true}"""
    dag_run = context.get('dag_run')
    conf = (dag_run.conf if dag_run and dag_run.conf else {}) or {}
    boards = tuple(conf.get('boards') or DEFAULT_BOARDS)
    return ParsStockTickers().run(boards=boards, dry_run=bool(conf.get('dry_run', False)))


with DAG(
        dag_id='wf_load_stock_universe',
        default_args=default_args,
        description='Загрузка списка акций MOEX в rdv.tickers (ручной запуск, мастер-DAG не вызывает)',
        start_date=datetime(2026, 11, 20),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        tags=['moex', 'tickers'],
) as dag:
    load_stock_tickers = PythonOperator(
        task_id='load_stock_tickers',
        python_callable=load_universe,
    )
