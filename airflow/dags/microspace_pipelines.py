from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from microspace_pipeline import (
    SAMPLE_FILE,
    bronze_object_name,
    download_object_text,
    load_quarantine,
    load_staging,
    minio_client,
    parse_planogram_csv,
    upload_sample_to_bronze,
)

default_args = {"owner": "microspace", "retries": 1, "retry_delay": timedelta(minutes=5)}


def ingest_task():
    client = minio_client()
    object_name = bronze_object_name()
    return upload_sample_to_bronze(client, SAMPLE_FILE, object_name)


with DAG(
    dag_id="ingest_vendor_planogram",
    default_args=default_args,
    description="Land vendor planogram file to MinIO bronze",
    schedule="@daily",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["microspace", "bronze"],
) as ingest_dag:
    PythonOperator(
        task_id="upload_bronze",
        python_callable=ingest_task,
    )


def validate_task():
    client = minio_client()
    object_name = bronze_object_name()
    try:
        text = download_object_text(client, object_name)
        source = f"s3://planograms/{object_name}"
    except Exception:
        with open(SAMPLE_FILE, encoding="utf-8") as handle:
            text = handle.read()
        source = SAMPLE_FILE
    valid, quarantine = parse_planogram_csv(text)
    staged = load_staging(valid, source)
    quarantined = load_quarantine(quarantine, source)
    return {"staged": staged, "quarantined": quarantined}


with DAG(
    dag_id="validate_and_stage",
    default_args=default_args,
    description="Validate bronze planogram and load Postgres staging",
    schedule=None,
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["microspace", "silver"],
) as validate_dag:
    PythonOperator(
        task_id="validate_and_load",
        python_callable=validate_task,
    )


with DAG(
    dag_id="promote_to_serving",
    default_args=default_args,
    description="Run Flink batch job to Cassandra serving tables",
    schedule=None,
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["microspace", "gold"],
) as promote_dag:
    BashOperator(
        task_id="run_flink_batch",
        bash_command="""
        flink run -d /opt/flink/usrlib/flink-jobs.jar \
          --input ${SAMPLE_PLANOGRAM_FILE:-/opt/airflow/data/samples/planogram_2026-06-01.csv} \
          --cassandra-host ${CASSANDRA_HOST:-cassandra} \
          --cassandra-port ${CASSANDRA_PORT:-9042}
        """,
    )

    BashOperator(
        task_id="run_flink_stream",
        bash_command="""
        flink run -d /opt/flink/usrlib/flink-jobs.jar \
          --class io.reference.microspace.flink.SpaceChangeStreamJob \
          --input ${SPACE_CHANGE_FILE:-/opt/airflow/data/samples/space_changes_2026-06.csv} \
          --cassandra-host ${CASSANDRA_HOST:-cassandra} \
          --cassandra-port ${CASSANDRA_PORT:-9042}
        """,
    )
