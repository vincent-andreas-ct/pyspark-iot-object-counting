from datetime import timedelta

import pendulum
from airflow.models import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG(
    dag_id="object_counting",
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
        name="iot_object_counting_{{ data_interval_start.in_timezone('Asia/Jakarta').format('YYYY_MM_DD_HH_00_00') }}",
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
