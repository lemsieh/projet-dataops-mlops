from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator

default_args = {
    'owner': 'dataops',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'soil_moisture_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline for soil moisture data',
    schedule_interval=timedelta(hours=1),
    catchup=False
)

create_analytical_table = PostgresOperator(
    task_id='create_analytical_table',
    postgres_conn_id='postgres_default',
    sql="""
    CREATE TABLE IF NOT EXISTS analytical_soil_moisture (
        id SERIAL PRIMARY KEY,
        time_window TIMESTAMP NOT NULL,
        avg_humidity FLOAT NOT NULL,
        max_humidity FLOAT NOT NULL,
        min_humidity FLOAT NOT NULL,
        total_irrigation_minutes INTEGER NOT NULL
    );
    """,
    dag=dag
)

filter_anomalies = PostgresOperator(
    task_id='filter_anomalies',
    postgres_conn_id='postgres_default',
    sql="""
    INSERT INTO data_quality_logs (timestamp, humidity, error_type)
    SELECT timestamp, humidity, 'Out of Bounds (0-100)'
    FROM raw_soil_moisture
    WHERE timestamp >= NOW() - INTERVAL '2 hour'
    AND (humidity < 0 OR humidity > 100)
    AND NOT EXISTS (
        SELECT 1 FROM data_quality_logs dql 
        WHERE dql.timestamp = raw_soil_moisture.timestamp
    );
    """,
    dag=dag
)

aggregate_data = PostgresOperator(
    task_id='aggregate_data',
    postgres_conn_id='postgres_default',
    sql="""
    WITH valid_data AS (
        SELECT *, 
          LAG(irrigation_status) OVER (ORDER BY timestamp) as prev_status
        FROM raw_soil_moisture
        WHERE humidity >= 0 AND humidity <= 100
        AND timestamp >= NOW() - INTERVAL '1 hour'
    )
    INSERT INTO analytical_soil_moisture (time_window, avg_humidity, max_humidity, min_humidity, total_irrigation_minutes, pump_starts)
    SELECT 
        date_trunc('hour', timestamp) AS time_window,
        AVG(humidity) AS avg_humidity,
        MAX(humidity) AS max_humidity,
        MIN(humidity) AS min_humidity,
        SUM(irrigation_status) AS total_irrigation_minutes,
        SUM(CASE WHEN irrigation_status = 1 AND prev_status = 0 THEN 1 ELSE 0 END) AS pump_starts
    FROM valid_data
    GROUP BY date_trunc('hour', timestamp)
    ON CONFLICT DO NOTHING;
    """,
    dag=dag
)

create_analytical_table >> filter_anomalies >> aggregate_data
