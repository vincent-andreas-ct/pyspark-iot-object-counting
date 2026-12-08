# pyspark-iot-object-counting

PySpark application for hourly batch aggregation job from an IoT object counting sensor.
<br>IoT data stored in PostgreSQL database with an interval of 5-minutes (polling) from 1000+ IoT sensors.
<br>To support analytical dashboard, the data then aggregated in hourly bucket (1h) and stored in another PostgreSQL data warehouse instance.