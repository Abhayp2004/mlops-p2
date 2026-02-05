from airflow import DAG
from airflow.providers.google.cloud.transfers.gcs_to_local import GCSToLocalFilesystemOperator
from airflow.providers.google.cloud.operators.gcs import GCSListObjectsOperator
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from datetime import datetime
import pandas as pd
from sqlalchemy import create_engine


def load_to_sql(file_path: str):
    """
    Load CSV data into Postgres using Airflow connection
    """
    conn = BaseHook.get_connection("postgres_default")

    engine = create_engine(
        f"postgresql+psycopg2://{conn.login}:{conn.password}"
        f"@{conn.host}:{conn.port}/{conn.schema}"
    )

    #TRANSFORM STEP...
    df = pd.read_csv(file_path)
    df.to_sql(
        name="titanic",
        con=engine,
        if_exists="replace",
        index=False
    )


with DAG(
    dag_id="extract_titanic_data",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["gcs", "postgres", "etl"],
) as dag:

    #Extract STEP...
    list_files = GCSListObjectsOperator(
        task_id="list_files",
        bucket="mybucket_mlops-p2",
        gcp_conn_id="google_cloud_default",
    )

    download_file = GCSToLocalFilesystemOperator(
        task_id="download_file",
        bucket="mybucket_mlops-p2",
        object_name="Titanic-Dataset.csv",
        filename="/tmp/Titanic-Dataset.csv",
        gcp_conn_id="google_cloud_default",
    )
    
    ##LOAD STEP...
    load_data = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_sql,
        op_kwargs={"file_path": "/tmp/Titanic-Dataset.csv"},
    )

    list_files >> download_file >> load_data