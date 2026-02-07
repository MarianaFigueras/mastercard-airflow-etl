from datetime import datetime, timedelta
from pathlib import Path
import sys

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


# Dentro del contenedor, /opt/airflow es el "root" del proyecto
PROJECT_PATH = Path("/opt/airflow/dags/master_project")

# Para poder importar master_etl.py
sys.path.append(str(PROJECT_PATH))

from master_etl import setup_logger, extract_master, transform_master, load_master  # noqa: E402


default_args = {
    "owner": "mariana",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}


def extract_task(**context):
    logger = setup_logger(PROJECT_PATH)
    excel_path = extract_master(PROJECT_PATH, logger)
    context["ti"].xcom_push(key="excel_path", value=str(excel_path))


def transform_task(**context):
    logger = setup_logger(PROJECT_PATH)
    excel_path_str = context["ti"].xcom_pull(
        key="excel_path",
        task_ids="extract"
    )
    excel_path = Path(excel_path_str)
    excel_path = transform_master(PROJECT_PATH, excel_path, logger)
    context["ti"].xcom_push(key="excel_path", value=str(excel_path))


def load_task(**context):
    logger = setup_logger(PROJECT_PATH)
    excel_path_str = context["ti"].xcom_pull(
        key="excel_path",
        task_ids="transform"
    )
    excel_path = Path(excel_path_str)
    load_master(PROJECT_PATH, excel_path, logger)


with DAG(
    dag_id="master_etl",
    description="MASTER ETL: PDFs -> COSTOS -> ASIENTO_SAP",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,  # manual por ahora (después lo hacemos mensual)
    catchup=False,
    tags=["master", "etl"],
) as dag:

    t_extract = PythonOperator(
        task_id="extract",
        python_callable=extract_task,
    )

    t_transform = PythonOperator(
        task_id="transform",
        python_callable=transform_task,
    )

    t_load = PythonOperator(
        task_id="load",
        python_callable=load_task,
    )

    t_extract >> t_transform >> t_load
