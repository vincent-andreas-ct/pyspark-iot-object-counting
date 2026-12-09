from datetime import timedelta

import pendulum
from airflow.models import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

with DAG(
    dag_id="hourly_job_object_counting",
    description="Hourly job of IoT object counting sensor data with Spark",
    schedule="00 * * * *",
    start_date=pendulum.datetime(year=2025, month=10, day=1, tz="Asia/Jakarta"),
    catchup=False,
    default_args={
        "owner": "data-engineer",
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["iot", "spark", "hourly"],
) as dag:
    delete_obj_counting = SQLExecuteQueryOperator(
        task_id="delete_obj_counting",
        conn_id="dwh-dataset",
        sql="""
            DELETE FROM iot.fact_object_counting
            WHERE 
                datetime_analitic >= '{{ data_interval_start.in_timezone('Asia/Jakarta').format('YYYY-MM-DD HH:00:00') }}'
                AND 
                datetime_analitic < '{{ data_interval_end.in_timezone('Asia/Jakarta').format('YYYY-MM-DD HH:00:00') }}'""",
    )

    hourly_obj_counting = SparkSubmitOperator(
        task_id="hourly_obj_counting",
        application="{{ var.value.hdfs_pipeline_url }}/pyspark_iot_object_counting.py",
        conf={
            "spark.ui.enabled": False,
            "spark.hadoop.hadoop.security.credential.provider.path": "{{ var.value.hdfs_credentials_path }}",
            "spark.jars": "{{ var.value.hdfs_jar_path }}/postgresql-42.7.5.jar",
            "spark.sql.session.timeZone": "Asia/Jakarta",
        },
        conn_id="spark_default",
        name="iot_object_counting_{{ data_interval_start.in_timezone('Asia/Jakarta').format('YYYYMMDD_HHmmss') }}",
        application_args=[
            "--start-date",
            "{{ data_interval_start.in_timezone('Asia/Jakarta').format('YYYY-MM-DD HH:00:00') }}",
            "--end-date",
            "{{ data_interval_end.in_timezone('Asia/Jakarta').format('YYYY-MM-DD HH:00:00') }}",
        ],
        env_vars={
            "SPARK_HOME": "{{ var.value.SPARK_HOME }}",
            "HADOOP_CONF_DIR": "{{ var.value.HADOOP_CONF_DIR }}",
            "HADOOP_USER_NAME": "{{ var.value.HADOOP_USER_NAME }}",
        },
        deploy_mode="client",
    )

    delete_obj_counting >> hourly_obj_counting
