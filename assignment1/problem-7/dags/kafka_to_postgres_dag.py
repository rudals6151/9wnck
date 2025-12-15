"""
Airflow DAG: Kafka to PostgreSQL Pipeline
This DAG runs every 5 minutes and submits a Spark job to read from Kafka
and write to PostgreSQL.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 12, 15),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

dag = DAG(
    'kafka_to_postgres_dag',
    default_args=default_args,
    description='Read from Kafka and write to PostgreSQL using Spark',
    schedule_interval='*/5 * * * *',  # Every 5 minutes
    catchup=False,
    tags=['kafka', 'spark', 'postgres'],
)

def log_start():
    """Log the start of the DAG"""
    print("=" * 60)
    print("Starting Kafka to PostgreSQL Pipeline")
    print(f"Execution Time: {datetime.now()}")
    print("=" * 60)

def log_end():
    """Log the end of the DAG"""
    print("=" * 60)
    print("Pipeline completed successfully!")
    print(f"Completion Time: {datetime.now()}")
    print("=" * 60)

# Task 1: Log start
start_task = PythonOperator(
    task_id='log_start',
    python_callable=log_start,
    dag=dag,
)

# Task 2: Submit Spark job
spark_submit_task = SparkSubmitOperator(
    task_id='spark_kafka_to_postgres',
    application='/opt/spark-jobs/consume_kafka_to_postgres_batch.py',
    conn_id='spark_default',
    conf={
        'spark.master': 'spark://spark-master:7077',
        'spark.jars': '/opt/spark/jars/postgresql-42.7.1.jar,'
                      '/opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.0.jar,'
                      '/opt/spark/jars/kafka-clients-3.5.0.jar,'
                      '/opt/spark/jars/commons-pool2-2.11.1.jar,'
                      '/opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.0.jar',
        'spark.driver.memory': '1g',
        'spark.executor.memory': '1g',
        'spark.sql.streaming.forceDeleteTempCheckpointLocation': 'true',
    },
    verbose=True,
    dag=dag,
)

# Task 3: Log end
end_task = PythonOperator(
    task_id='log_end',
    python_callable=log_end,
    dag=dag,
)

# Define task dependencies
start_task >> spark_submit_task >> end_task
