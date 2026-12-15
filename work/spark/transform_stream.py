#!/usr/bin/env python3
"""Exercice 4 : transforme weather_stream et crée les alertes météo."""

from __future__ import annotations

from pyspark.sql import functions as F

from spark_common import KAFKA_BROKERS, RAW_WEATHER_SCHEMA, get_spark, kafka_value_frame, read_kafka_json


def main() -> None:
    spark = get_spark("weather-transform")
    raw = read_kafka_json(spark, "weather_stream", RAW_WEATHER_SCHEMA)

    weather = (
        raw.where(F.col("city").isNotNull() & F.col("country").isNotNull())
        .withColumn("event_time", F.coalesce(F.to_timestamp("event_time"), F.col("kafka_timestamp")))
        .withColumn(
            "wind_alert_level",
            F.when(F.col("windspeed") < 10, F.lit("level_0"))
            .when(F.col("windspeed") <= 20, F.lit("level_1"))
            .otherwise(F.lit("level_2")),
        )
        .withColumn(
            "heat_alert_level",
            F.when(F.col("temperature") < 25, F.lit("level_0"))
            .when(F.col("temperature") <= 35, F.lit("level_1"))
            .otherwise(F.lit("level_2")),
        )
        .drop("kafka_timestamp")
    )

    query = (
        kafka_value_frame(weather)
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("topic", "weather_transformed")
        .option("checkpointLocation", "/home/jovyan/work/checkpoints/transform")
        .outputMode("append")
        .start()
    )
    print("Transformation démarrée : weather_stream -> weather_transformed")
    query.awaitTermination()


if __name__ == "__main__":
    main()
