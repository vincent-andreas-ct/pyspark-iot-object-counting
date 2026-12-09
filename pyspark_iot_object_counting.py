from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from pyspark.sql import types as dtype


class DummyClass:
    def __init__(self, start_date, end_date):
        self.start_date = start_date
        self.end_date = end_date


def main(spark: SparkSession):
    credentials = spark_session._jsc.hadoopConfiguration()
    ods_url = "".join(
        [
            "jdbc:postgresql://",
            "".join(credentials.getPassword("ods.postgres.hostname")),
            ":",
            "".join(credentials.getPassword("ods.postgres.port")),
            "/",
            "".join(credentials.getPassword("ods.postgres.dbname")),
        ]
    )
    dwh_url = "".join(
        [
            "jdbc:postgresql://",
            "".join(credentials.getPassword("dwh.postgres.hostname")),
            ":",
            "".join(credentials.getPassword("dwh.postgres.port")),
            "/",
            "".join(credentials.getPassword("dwh.postgres.dbname")),
        ]
    )
    jdbc_params = {
        "sessionInitStatement": "SET application_name='iot_object_counting'; SET enable_seqscan=OFF;",
        "driver": "org.postgresql.Driver",
        "numPartitions": "16",
    }

    # Register source table
    args = DummyClass(start_date="2026-12-09 09:00:00", end_date="2026-12-09 10:00:00")
    object_params = jdbc_params.copy()
    object_params["dbtable"] = f"""(
        SELECT
        	"key",
        	cameraname,
        	department,
        	person,
        	car,
        	motorcycle,
        	bus,
        	truck,
        	animal,
        	datetime_analitic,
            EXTRACT(EPOCH FROM datetime_analitic) dt_parts
        FROM
        	cctv_343.internal_object_counting
        WHERE 
        	datetime_analitic >= '{args.start_date}'
        	AND datetime_analitic < '{args.end_date}') AS object_tbl"""
    object_params["partitionColumn"] = "dt_parts"
    object_params["lowerBound"] = int(
        datetime.strptime(args.start_date, "%Y-%m-%d %H:%M:%S").timestamp()
    )
    object_params["upperBound"] = int(
        datetime.strptime(args.end_date, "%Y-%m-%d %H:%M:%S").timestamp()
    )
    object_params["url"] = ods_url
    object_params["user"] = "".join(credentials.getPassword("ods.postgres.user"))
    object_params["password"] = "".join(
        credentials.getPassword("ods.postgres.password")
    )
    object_df = spark.read.format("jdbc").options(**object_params).load()

    # Aggregate object table
    agg_df = object_df.groupby(
        func.col("key").astype(dtype.IntegerType()).alias("camerakey"),
        "cameraname",
        "department",
        func.date_trunc("hour", func.col("datetime_analitic")).alias(
            "datetime_analitic"
        ),
    ).agg(
        func.sum(func.col("person").astype(dtype.IntegerType())).alias("total_person"),
        func.sum(func.col("car").astype(dtype.IntegerType())).alias("total_car"),
        func.sum(func.col("motorcycle").astype(dtype.IntegerType())).alias(
            "total_motorcycle"
        ),
        func.sum(func.col("bus").astype(dtype.IntegerType())).alias("total_bus"),
        func.sum(func.col("truck").astype(dtype.IntegerType())).alias("total_truck"),
        func.sum(func.col("animal").astype(dtype.IntegerType())).alias("total_animal"),
    )

    # Send to target table
    target_params = jdbc_params.copy()
    target_params["url"] = dwh_url
    target_params["user"] = "".join(credentials.getPassword("dwh.postgres.user"))
    target_params["password"] = "".join(
        credentials.getPassword("dwh.postgres.password")
    )
    target_params["dbtable"] = "iot.fact_object_counting"
    agg_df.write.format("jdbc").options(**target_params).mode("append").save()


if __name__ == "__main__":
    spark_session = SparkSession.builder.getOrCreate()
    main(spark_session)
