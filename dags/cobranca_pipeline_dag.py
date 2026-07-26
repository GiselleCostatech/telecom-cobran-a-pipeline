"""
DAG - Pipeline de Risco de Cobrança (telecom BR)
Orquestra: ingestão Bronze -> qualidade -> dbt (Silver/Gold) -> publicação do mart.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

from tests.quality_cdr import run_quality_checks
from src.ingest import main as ingest_main

default_args = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2026, 7, 1),
}

with DAG(
    dag_id="cobranca_pipeline",
    default_args=default_args,
    schedule="0 6 * * *",  # todo dia 06:00
    catchup=False,
    description="Detecta risco de cobranca indevida a partir do CDR antes da fatura.",
) as dag:

    ingest = PythonOperator(task_id="ingest_bronze", python_callable=ingest_main)

    quality = PythonOperator(task_id="quality_checks", python_callable=run_quality_checks)

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd dbt && dbt deps && dbt run --target dev",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd dbt && dbt test --target dev",
    )

    # se o quality falhar, o dbt nao roda (gate de conformidade)
    ingest >> quality >> dbt_run >> dbt_test
