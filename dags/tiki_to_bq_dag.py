from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.crawl import crawl_all_products_with_chunk
from src.extract_ids import get_all_product_ids
from src.transform import transform_product_task
from src.load import load_to_bq_task

default_args = {
    "owner": "data_engineer",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="tiki_to_bigquery_v2",          # giữ nguyên dag_id này cũng được
    default_args=default_args,
    start_date=datetime(2025, 11, 29),
    schedule_interval="0 */3 * * *",
    catchup=False,
    tags=["tiki", "bigquery", "etl"],
) as dag:
    extract_ids = PythonOperator(
        task_id="extract_ids",
        python_callable=get_all_product_ids,
    )

    crawl = PythonOperator(
        task_id="crawl_product",
        python_callable=crawl_all_products_with_chunk,
    )

    transform = PythonOperator(
        task_id="transform_product",
        python_callable=transform_product_task,
    )

    load = PythonOperator(
        task_id="load_to_bq",
        python_callable=load_to_bq_task,
    )

extract_ids >> crawl >> transform >> load
