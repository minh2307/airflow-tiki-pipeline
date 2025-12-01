FROM apache/airflow:2.10.2-python3.11

USER airflow

# Cài thêm thư viện Python cần cho ETL
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Copy DAGs & source code vào trong container
COPY dags/ /opt/airflow/dags/
COPY src/ /opt/airflow/src/

ENV PYTHONPATH=/opt/airflow
