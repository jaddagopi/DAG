# IMPORTs




from datetime import datetime, timedelta

from airflow import DAG
from google.cloud import bigquery
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


# Default arguments
default_args = {
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=20)
}


# Python function to create BigQuery dataset
def createds():

    client = bigquery.Client()

    dataset_id = f"{client.project}.gopi_2118"

    dataset = bigquery.Dataset(dataset_id)
    dataset.location = "US"

    dataset = client.create_dataset(
        dataset,
        exists_ok=True,
        timeout=30
    )

    print(f"Dataset created: {dataset.full_dataset_id}")


# Define DAG
with DAG(
    dag_id='sample_dag',
    description='Sample DAG for GCP and BigQuery operations',
    start_date=datetime(2026, 1, 1),
    schedule='0 * * * *',
    catchup=False,
    default_args=default_args
) as dag:

    # Task 1: Create GCS bucket
    t1 = BashOperator(
        task_id='create_bucket',
        bash_command='gcloud storage buckets create gs://gopi-211806 || gcloud storage buckets describe gs://gopi-211806'
    )

    # Task 2: Copy file into GCS bucket
    t2 = BashOperator(
        task_id='copy_file',
        bash_command='gcloud storage cp gs://gopi-218/HospitalityEmployees.csv gs://gopi-211806/'
    )

    # Task 3: Create BigQuery dataset
    t3 = PythonOperator(
        task_id='create_dataset',
        python_callable=createds
    )

    # Task 4: Create BigQuery table
    t4 = BashOperator(
        task_id='create_table',
        bash_command='bq mk --table gopi-happi:gopi_2118.gopi_11'
    )

    # Task 5: Load CSV data into BigQuery
    t5 = BashOperator(
        task_id='load_data_to_bigquery',
        bash_command='bq load --autodetect --replace --skip_leading_rows=1 --source_format=CSV gopi-happi:gopi_2118.gopi_11 gs://gopi-211806/HospitalityEmployees.csv'
    )

    # Task dependencies
    t1 >> t2 >> t3 >> t4 >> t5

