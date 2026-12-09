# pyspark-iot-object-counting

PySpark batch ETL and Airflow DAG for hourly aggregation of IoT object-counting sensor data. Raw sensor polling data (5-minutes intervals from 1000+ CCTV sensors) is stored in a PostgreSQL data lake, aggregated into 1-hour buckets (Asia/Jakarta) with PySpark and loaded into another PostgreSQL data warehouse for analytical dashboards.

```text
ODS PostgreSQL (cctv_343.internal_object_counting)
       │  Spark JDBC read (16 partitions, fetchsize=10000)
       ▼
PySpark Aggregation (hourly bucket by camera, Asia/Jakarta)
       │
       ▼
Airflow DAG: delete_obj_counting ──▶ hourly_obj_counting (append)
       │
       ▼
DWH PostgreSQL (iot.fact_object_counting)
```

## Project Structure
* `hourly_job_object_counting.py` — Airflow DAG that deletes the target table hour window and triggers the PySpark job.
* `pyspark_iot_object_counting.py` — PySpark application that reads from PostgreSQL data lake with hour window argument [`--start-date`, `--end-date`], aggregates sums per camera per hour and writes to PostgreSQL data warehouse target table.

## Prerequisites
| | Version |
| --- | --- |
| Python | 3.12 |
| Apache Spark | 3.5.5 |
| pyspark | 3.5.5 |
| `apache-airflow` | 2.10.5 |
| `apache-airflow-providers-apache-spark` | 5.0.0 |
| `apache-airflow-providers-common-sql` | 1.21.0 |
| PostgreSQL JDBC driver | `postgresql-42.7.5.jar` |


## Configuration
### 1. Airflow Connections
| Conn ID | Purpose |
| --- | --- |
| dwh-dataset | PostgreSQL data warehouse connection (task: `delete_obj_counting`) |
| spark_default | Apache Spark cluster connection, deployed with YARN as the Resource Manager (task: `hourly_obj_counting`) |