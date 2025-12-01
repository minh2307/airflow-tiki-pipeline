"""Load task for BigQuery.

The DAG expects to import `load_to_bq_task` from `src.load`.
Provide a small wrapper for backwards compatibility.
"""

import pandas as pd
from airflow.exceptions import AirflowException

# Delay importing google.cloud.bigquery until runtime inside the function
# to avoid import-time failures when the library isn't installed in some environments.


def load_to_bq(**context):
    # import BigQuery client lazily to keep module import safe
    from google.cloud import bigquery

    ti = context["ti"]
    print("🔍 Đang pull XCom từ task transform (các task id thử: transform_product, transform_product_task) key='transformed_df'...")

    transformed_json = None
    tried = []
    for tid in ("transform_product", "transform_product_task"):
        tried.append(tid)
        try:
            transformed_json = ti.xcom_pull(task_ids=tid, key="transformed_df")
        except Exception:
            transformed_json = None
        if transformed_json:
            source_task = tid
            break

    if not transformed_json:
        # try fallback: maybe transform pushed full df under same key but different task id, or pushed columns only
        print(
            f"⚠️ Không tìm thấy 'transformed_df' trong các task ids thử: {tried}")
        # try getting any columns list pushed for debugging
        cols = None
        for tid in tried:
            try:
                cols = ti.xcom_pull(task_ids=tid, key="transformed_df_columns")
            except Exception:
                cols = None
            if cols:
                print(f"ℹ️ Found transformed_df_columns from {tid}: {cols}")
                break

        raise AirflowException(
            "Không có data để load vào BigQuery. Checked XCom keys 'transformed_df' for tasks: " +
            ",".join(tried) +
            ". Kiểm tra logs của task transform để đảm bảo nó push XCom với key='transformed_df'."
        )

    # Convert JSON string → DataFrame
    df = pd.read_json(transformed_json, orient="records")

    if df.empty:
        print("⚠️ DataFrame đọc từ XCom rỗng. Không load vào BigQuery.")
        raise AirflowException("DataFrame rỗng, không thể load vào BigQuery")

    print(f"✅ Đọc được {len(df)} rows từ XCom, các cột: {df.columns.tolist()}")

    # BigQuery config – read from Airflow Variables or environment variables
    # Priority: Airflow Variable -> environment variable -> (no default)
    import os
    from airflow.models import Variable

    project_id = Variable.get(
        "gcp_project", default_var=None) or os.getenv("GCP_PROJECT")
    dataset_id = Variable.get(
        "gcp_dataset", default_var=None) or os.getenv("GCP_DATASET")
    table_id = Variable.get(
        "gcp_table", default_var=None) or os.getenv("GCP_TABLE")

    # Validate config and provide clear guidance if not set
    missing_cfg = [name for name, val in (
        ("project_id", project_id), ("dataset_id",
                                     dataset_id), ("table_id", table_id)
    ) if not val]
    if missing_cfg:
        raise AirflowException(
            "BigQuery configuration missing: " + ",".join(missing_cfg) +
            ".\nSet them via Airflow Variables 'gcp_project', 'gcp_dataset', 'gcp_table' or environment variables 'GCP_PROJECT', 'GCP_DATASET', 'GCP_TABLE'.\n" +
            "Also ensure Google credentials are available (set 'GOOGLE_APPLICATION_CREDENTIALS' to a service account JSON or configure ADC)."
        )

    full_table_id = f"{project_id}.{dataset_id}.{table_id}"

    # Instantiate client (uses ADC or GOOGLE_APPLICATION_CREDENTIALS)
    try:
        client = bigquery.Client(project=project_id)
    except Exception as e:
        raise AirflowException(
            "Failed to create BigQuery client: " + str(e) +
            ".\nEnsure 'google-cloud-bigquery' is installed and credentials are configured."
        )

    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND  # hoặc WRITE_TRUNCATE
    )

    print(f"🚀 Bắt đầu load vào BigQuery table: {full_table_id} ...")
    load_job = client.load_table_from_dataframe(
        df,
        full_table_id,
        job_config=job_config,
    )

    # Chờ job hoàn thành & bắt lỗi nếu có
    load_job.result()

    dest_table = client.get_table(full_table_id)
    print(f"✅ Đã load {len(df)} rows vào {full_table_id}")
    print(f"📊 Tổng số rows trong bảng hiện tại: {dest_table.num_rows}")

    return None


def load_to_bq_task(**context):
    """Wrapper kept for DAG import compatibility.

    Some DAGs import `load_to_bq_task` from `src.load`. The actual implementation
    lives in `load_to_bq`; this wrapper simply delegates to it.
    """
    return load_to_bq(**context)
