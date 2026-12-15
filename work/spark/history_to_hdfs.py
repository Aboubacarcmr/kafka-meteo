#!/usr/bin/env python3
"""Exercice 9 : consomme weather_history_raw et le partitionne dans HDFS."""

from __future__ import annotations

from pyspark.sql import functions as F

from spark_common import HDFS_URI, RAW_WEATHER_SCHEMA, get_spark, read_kafka_json


def main() -> None:
    spark = get_spark("history-to-hdfs")
    history = (
        read_kafka_json(spark, "weather_history_raw", RAW_WEATHER_SCHEMA)
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("year", F.year("event_time"))
        .drop("kafka_timestamp")
    )
    query = (
        history.writeStream.format("json")
        .outputMode("append")
        .option("path", f"{HDFS_URI}/hdfs-data/weather_history_raw")
        .option("checkpointLocation", "/home/jovyan/work/checkpoints/history-to-hdfs")
        .partitionBy("country", "city", "year")
        .start()
    )
    print("Historique Kafka -> HDFS démarré.")
    query.awaitTermination()


if __name__ == "__main__":
    main()
