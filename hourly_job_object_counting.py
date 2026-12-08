from datetime import datetime

import pendulum
from airflow.models import DAG, Variable
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from dateutil.relativedelta import relativedelta

with DAG(
    dag_id="object_counting",
    description="Hourly job of IoT object counting sensor data with Spark",
    schedule="00 */1 * * *",
    start_date=pendulum.datetime(year=2025, month=10, day=1, tz="Asia/Jakarta"),
    catchup=False,
) as dag:
    hdfs_url = Variable.get("hdfs_url")
    now = datetime.now().astimezone(pendulum.timezone("Asia/Jakarta"))
    prev_hour = now - relativedelta(hours=1)

    hourly_obj_counting = SparkSubmitOperator(
        task_id="hourly_obj_counting",
        application=f"{hdfs_url}/pyspark_iot_object_counting.py",
        conf={
            "spark.ui.enabled": False,
            "spark.hadoop.hadoop.security.credential.provider.path": Variable.get(
                "db_credentials_hdfs"
            ),
        },
        conn_id="spark_default",
        name="pyspark_iot_object_counting",
        application_args=[
            "--start-date",
            prev_hour.strftime("%Y-%m-%d %H:00:00"),
            "--end-date",
            now.strftime("%Y-%m-%d %H:00:00"),
        ],
        env_vars={
            "SPARK_HOME": Variable.get("SPARK_HOME"),
            "HADOOP_CONF_DIR": Variable.get("HADOOP_CONF_DIR"),
            "HADOOP_USER_NAME": Variable.get("HADOOP_USER_NAME"),
        },
        deploy_mode="client",
    )
