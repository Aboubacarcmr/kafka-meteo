#!/usr/bin/env python3
"""Exercice 10 : calcule les records climatiques locaux à partir de HDFS."""

from __future__ import annotations

import argparse

from pyspark.sql import Window
from pyspark.sql import functions as F

from spark_common import HDFS_URI, KAFKA_BROKERS, get_spark, kafka_value_frame


def record_frame(frame, order_column: str, ascending: bool, record_type: str, value_column: str, unit: str):
    order = F.col(order_column).asc_nulls_last() if ascending else F.col(order_column).desc_nulls_last()
    window = Window.partitionBy("country", "city").orderBy(order)
    return (
        frame.where(F.col(order_column).isNotNull())
        .withColumn("rank", F.row_number().over(window))
        .where(F.col("rank") == 1)
        .select(
            "country",
            "city",
            F.lit(record_type).alias("record_type"),
            F.date_format("event_date", "yyyy-MM-dd").alias("record_date"),
            F.col(value_column).cast("double").alias("observed_value"),
            F.lit(unit).alias("unit"),
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Calculer les records météo depuis HDFS")
    parser.add_argument("--history-path", default=f"{HDFS_URI}/hdfs-data/weather_history_raw")
    parser.add_argument("--output-path", default=f"{HDFS_URI}/hdfs-data/weather_records")
    args = parser.parse_args()

    spark = get_spark("weather-records")
    history = (
        spark.read.json(args.history_path)
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("temperature_max", F.col("temperature_max").cast("double"))
        .withColumn("temperature_min", F.col("temperature_min").cast("double"))
        .withColumn("windspeed", F.col("windspeed").cast("double"))
        .withColumn("precipitation", F.col("precipitation").cast("double"))
    )
    rain_window = Window.partitionBy("country", "city").orderBy("event_date").rowsBetween(-6, 0)
    history = history.withColumn("precipitation_7_days", F.sum("precipitation").over(rain_window))

    hottest = record_frame(history, "temperature_max", False, "hottest_day", "temperature_max", "C")
    coldest = record_frame(history, "temperature_min", True, "coldest_day", "temperature_min", "C")
    windiest = record_frame(history, "windspeed", False, "strongest_wind_gust", "windspeed", "m/s")
    rainiest = record_frame(history, "precipitation_7_days", False, "rainiest_7_day_period", "precipitation_7_days", "mm")
    records = hottest.unionByName(coldest).unionByName(windiest).unionByName(rainiest)

    records.write.mode("overwrite").partitionBy("country", "city").json(args.output_path)
    kafka_value_frame(records).write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BROKERS).option(
        "topic", "weather_records"
    ).save()
    records.orderBy("country", "city", "record_type").show(truncate=False)


if __name__ == "__main__":
    main()
