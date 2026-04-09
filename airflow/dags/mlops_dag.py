from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'mlops',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'soil_moisture_mlops_pipeline',
    default_args=default_args,
    description='MLOps pipeline for soil moisture prediction',
    schedule_interval=timedelta(days=1),
    catchup=False
)

train_model_task = BashOperator(
    task_id='train_soil_moisture_model',
    bash_command='python /opt/airflow/mlops/train.py',
    env={
        'DB_HOST': 'postgres',
        'DB_USER': 'airflow',
        'DB_PASSWORD': 'airflow',
        'DB_NAME': 'airflow',
        'MLFLOW_TRACKING_URI': 'http://mlflow:5000'
    },
    dag=dag
)

train_model_task
