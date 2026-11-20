from datetime import datetime, timedelta, date
from airflow import DAG
from airflow.operators.python import PythonOperator
from backend_parsing.kafka.kafka_conf import KafkaMetods
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from flow_conf import Flow_metods
from greenplum.idl_stock_features import load_stock_features
from greenplum.idl_ofz_curve import load_ofz_curve
import time

default_args = {
    'owner': 'test_user',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=30),
}

flow_methods = Flow_metods()
kafka_metods = KafkaMetods()


def check_db():
    return flow_methods.check_db_connection()


def chek_kafka():
    return flow_methods.check_kafka_connection()


def end_task(**context):
    return flow_methods.end_task(**context)


with DAG(
        dag_id='wf_update_link_bbridge_dag',
        default_args=default_args,
        description='Обновление link и bridge в RDV, затем пересчёт слоя IDL',
        start_date=datetime(2026, 4, 6),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        tags=['moex', 'rdv', 'bridge', 'idl'],
        template_searchpath=['/opt/airflow/backend_parsing/sql_csripts']
) as dag:
    start_run_dag = PythonOperator(
        task_id='start_dag',
        python_callable=lambda: time.sleep(3)
    )

    chek_db = PythonOperator(
        task_id='chek_connection_db',
        python_callable=check_db
    )

    chek_kafka = PythonOperator(
        task_id='chek_connection_kafka',
        python_callable=chek_kafka
    )

    update_link = SQLExecuteQueryOperator(
        task_id='update_link',
        conn_id='greenplum',
        sql='link.sql'
    )

    dammy_step = PythonOperator(
        task_id='dammy_step',
        python_callable=lambda: time.sleep(3)
    )

    load_bbridge_stocks = SQLExecuteQueryOperator(
        task_id='load_bbridge_stocks',
        conn_id='greenplum',
        sql='bridge_stock.sql'
    )

    load_bridge_dividend = SQLExecuteQueryOperator(
        task_id='load_bridge_dividend',
        conn_id='greenplum',
        sql='bridge_dividend.sql'
    )

    load_bridge_bond = SQLExecuteQueryOperator(
        task_id='load_bridge_bond',
        conn_id='greenplum',
        sql='bridge_bond.sql'
    )

    # ---------- IDL ----------
    create_idl = SQLExecuteQueryOperator(
        task_id='create_idl',
        conn_id='greenplum',
        sql='idl_create.sql'
    )

    load_idl_stock_daily = SQLExecuteQueryOperator(
        task_id='load_idl_stock_daily',
        conn_id='greenplum',
        sql='idl_stock_daily.sql'
    )

    load_idl_instrument_daily = SQLExecuteQueryOperator(
        task_id='load_idl_instrument_daily',
        conn_id='greenplum',
        sql='idl_instrument_daily.sql'
    )

    load_idl_stock_features = PythonOperator(
        task_id='load_idl_stock_features',
        python_callable=load_stock_features
    )

    load_idl_bond_ref = SQLExecuteQueryOperator(
        task_id='load_idl_bond_ref',
        conn_id='greenplum',
        sql='idl_bond_ref.sql'
    )

    load_idl_bond_daily = SQLExecuteQueryOperator(
        task_id='load_idl_bond_daily',
        conn_id='greenplum',
        sql='idl_bond_daily.sql'
    )

    load_idl_ofz_curve = PythonOperator(
        task_id='load_idl_ofz_curve',
        python_callable=load_ofz_curve
    )

    load_idl_bond_features = SQLExecuteQueryOperator(
        task_id='load_idl_bond_features',
        conn_id='greenplum',
        sql='idl_bond_features.sql'
    )

    load_idl_issuer_daily = SQLExecuteQueryOperator(
        task_id='load_idl_issuer_daily',
        conn_id='greenplum',
        sql='idl_issuer_daily.sql'
    )

    load_idl_signals = SQLExecuteQueryOperator(
        task_id='load_idl_signals',
        conn_id='greenplum',
        sql='idl_signals.sql'
    )

    load_idl_targets = SQLExecuteQueryOperator(
        task_id='load_idl_targets',
        conn_id='greenplum',
        sql='idl_targets.sql'
    )

    end_run_dag = PythonOperator(
        task_id='end_run_dag',
        python_callable=end_task
    )

    start_run_dag >> [chek_db, chek_kafka] >> update_link >> dammy_step >> [load_bbridge_stocks, load_bridge_dividend, load_bridge_bond] >> create_idl
    # акции
    create_idl >> load_idl_stock_daily >> load_idl_stock_features >> end_run_dag
    # облигации и кривая ОФЗ
    create_idl >> load_idl_bond_ref >> load_idl_bond_daily >> load_idl_ofz_curve >> end_run_dag
    # общий список инструментов — после акций и облигаций
    [load_idl_stock_daily, load_idl_bond_daily] >> load_idl_instrument_daily >> end_run_dag
    # этап 3: признаки облигаций (нужны кривая и ликвидность) и связка через эмитента
    [load_idl_ofz_curve, load_idl_instrument_daily] >> load_idl_bond_features
    [load_idl_bond_features, load_idl_stock_features] >> load_idl_issuer_daily >> end_run_dag
    # этап 4: сигналы и цели
    load_idl_issuer_daily >> [load_idl_signals, load_idl_targets] >> end_run_dag
