import argparse
from datetime import datetime
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from pyspark.sql import types as dtype


def main(spark: SparkSession):
    # Parse arguments
    parser = argparse.ArgumentParser(
        description="Hourly batch aggregation IoT object counting ETL"
    )
    parser.add_argument(
        "--start-date", required=True, help="Window start in format %Y-%m-%d %H:%M:%S"
    )
    parser.add_argument(
        "--end-date", required=True, help="Window end in format %Y-%m-%d %H:%M:%S"
    )
    args = parser.parse_args()

    # Global variables
    asiajkt_tz = ZoneInfo("Asia/Jakarta")

    credentials = spark._jsc.hadoopConfiguration()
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
    source_params = {
        "sessionInitStatement": "SET application_name='iot_object_counting'; SET TimeZone='Asia/Jakarta';",
        "driver": "org.postgresql.Driver",
        "numPartitions": "16",
        "fetchsize": "10000",
        "dbtable": f"""(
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
            	AND datetime_analitic < '{args.end_date}') AS object_tbl""",
        "partitionColumn": "dt_parts",
        "lowerBound": int(
            datetime.strptime(args.start_date, "%Y-%m-%d %H:%M:%S")
            .replace(tzinfo=asiajkt_tz)
            .timestamp()
        ),
        "upperBound": int(
            datetime.strptime(args.end_date, "%Y-%m-%d %H:%M:%S")
            .replace(tzinfo=asiajkt_tz)
            .timestamp()
        ),
        "url": ods_url,
        "user": "".join(credentials.getPassword("ods.postgres.user")),
        "password": "".join(credentials.getPassword("ods.postgres.password")),
    }

    # Register source table
    object_df = spark.read.format("jdbc").options(**source_params).load()

    # Aggregate object table
    agg_df = object_df.groupby(
        func.col("key").astype(dtype.IntegerType()).alias("camerakey"),
        "cameraname",
        "department",
        func.date_trunc("hour", func.col("datetime_analitic")).alias(
            "datetime_analitic"
        ),
    ).agg(
        func.sum(
            func.coalesce(func.col("person").astype(dtype.LongType()), func.lit(0))
        ).alias("total_person"),
        func.sum(
            func.coalesce(func.col("car").astype(dtype.LongType()), func.lit(0))
        ).alias("total_car"),
        func.sum(
            func.coalesce(func.col("motorcycle").astype(dtype.LongType()), func.lit(0))
        ).alias("total_motorcycle"),
        func.sum(
            func.coalesce(func.col("bus").astype(dtype.LongType()), func.lit(0))
        ).alias("total_bus"),
        func.sum(
            func.coalesce(func.col("truck").astype(dtype.LongType()), func.lit(0))
        ).alias("total_truck"),
        func.sum(
            func.coalesce(func.col("animal").astype(dtype.LongType()), func.lit(0))
        ).alias("total_animal"),
    )

    # Send to target table
    target_params = {
        "sessionInitStatement": "SET application_name='iot_object_counting'; SET TimeZone='Asia/Jakarta';",
        "driver": "org.postgresql.Driver",
        "url": dwh_url,
        "user": "".join(credentials.getPassword("dwh.postgres.user")),
        "password": "".join(credentials.getPassword("dwh.postgres.password")),
        "dbtable": "iot.fact_object_counting",
        "batchsize": "5000",
        "reWriteBatchedInserts": "true",
    }
    agg_df.coalesce(2).write.format("jdbc").options(**target_params).mode(
        "append"
    ).save()


if __name__ == "__main__":
    spark_session = SparkSession.builder.getOrCreate()
    try:
        main(spark_session)
    finally:
        spark_session.stop()
