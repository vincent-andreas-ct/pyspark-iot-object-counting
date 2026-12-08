import pendulum
from airflow.models import DAG, Variable
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG(
    dag_id="object_counting",
    description="Hourly job of IoT object counting sensor data with Spark",
    schedule="00 */1 * * *",
    start_date=pendulum.datetime(year=2025, month=10, day=1, tz="Asia/Jakarta"),
    catchup=False,
) as dag:
    SPAK_HOME = Variable.get("SPARK_HOME")
    HADOOP_CONF_DIR = Variable.get("HADOOP_CONF_DIR")
    HADOOP_USER_NAME = Variable.get("HADOOP_USER_NAME")

    hourly_obj_counting = SparkSubmitOperator(task_id="hourly_obj_counting")
