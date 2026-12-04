import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from flow_conf import Flow_metods
from greenplum.idl_stock_features import load_stock_features
from greenplum.idl_ofz_curve import load_ofz_curve

default_args = {
    'owner': 'test_user',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=30),
}

flow_methods = Flow_metods()


def check_greenplum():
    return flow_methods.check_greenplum_connection()


def end_task(**context):
    return flow_methods.end_task(**context)


def gp_sql(task_id: str, sql_file: str) -> SQLExecuteQueryOperator:
    """SQL-задача в Greenplum; файл берётся из template_searchpath."""
    return SQLExecuteQueryOperator(task_id=task_id, conn_id='greenplum', sql=sql_file)


with DAG(
        dag_id='wf_loading_idl_dag',
        default_args=default_args,
        description='Пересчёт слоя IDL в Greenplum: признаки, кривая ОФЗ, сигналы, цели (запускается из мастера после link/bridge)',
        start_date=datetime(2026, 4, 6),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        tags=['moex', 'idl'],
        template_searchpath=['/opt/airflow/backend_parsing/sql_csripts']
) as dag:
    start_run_dag = PythonOperator(
        task_id='start_dag',
        python_callable=lambda: time.sleep(3)
    )

    check_gp = PythonOperator(
        task_id='check_connection_greenplum',
        python_callable=check_greenplum
    )

    # справочники (схема dict) не пересобираются вместе с idl
    create_dict = gp_sql('create_dict', 'dict_create.sql')

    create_idl = gp_sql('create_idl', 'idl_create.sql')

    # акции
    load_idl_stock_daily = gp_sql('load_idl_stock_daily', 'idl_stock_daily.sql')
    load_idl_stock_features = PythonOperator(
        task_id='load_idl_stock_features',
        python_callable=load_stock_features
    )

    # облигации и кривая ОФЗ
    load_idl_bond_ref = gp_sql('load_idl_bond_ref', 'idl_bond_ref.sql')
    load_idl_bond_daily = gp_sql('load_idl_bond_daily', 'idl_bond_daily.sql')
    load_idl_ofz_curve = PythonOperator(
        task_id='load_idl_ofz_curve',
        python_callable=load_ofz_curve
    )

    # общий список инструментов
    load_idl_instrument_daily = gp_sql('load_idl_instrument_daily', 'idl_instrument_daily.sql')

    # признаки облигаций и связка через эмитента
    load_idl_bond_features = gp_sql('load_idl_bond_features', 'idl_bond_features.sql')
    load_idl_issuer_daily = gp_sql('load_idl_issuer_daily', 'idl_issuer_daily.sql')

    # сигналы и цели
    load_idl_signals = gp_sql('load_idl_signals', 'idl_signals.sql')
    load_idl_targets = gp_sql('load_idl_targets', 'idl_targets.sql')

    end_run_dag = PythonOperator(
        task_id='end_run_dag',
        python_callable=end_task
    )

    # ---------- Зависимости (те же, что были в wf_update_link_bbridge_dag) ----------
    start_run_dag >> check_gp >> create_dict >> create_idl
    # акции
    create_idl >> load_idl_stock_daily >> load_idl_stock_features
    # облигации и кривая ОФЗ
    create_idl >> load_idl_bond_ref >> load_idl_bond_daily >> load_idl_ofz_curve
    # общий список инструментов — после акций и облигаций
    [load_idl_stock_daily, load_idl_bond_daily] >> load_idl_instrument_daily
    # признаки облигаций (нужны кривая и ликвидность)
    [load_idl_ofz_curve, load_idl_instrument_daily] >> load_idl_bond_features
    # эмитент: акция + облигации
    [load_idl_bond_features, load_idl_stock_features] >> load_idl_issuer_daily
    # сигналы и цели
    load_idl_issuer_daily >> [load_idl_signals, load_idl_targets] >> end_run_dag
