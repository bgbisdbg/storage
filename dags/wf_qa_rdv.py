"""Блок 2: SQL-тесты слоя RDV (запускает cf_qa_master). Логика в dags/qa_common.py (airflow DAG)."""
from qa_common import build_qa_dag

dag = build_qa_dag("rdv")
