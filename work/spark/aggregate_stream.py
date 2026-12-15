#!/usr/bin/env python3
"""Exercice 5 : agrégats en fenêtres glissantes sur les données transformées."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark_common import HDFS_URI, KAFKA_BROKERS, TRANSFORMED_WEATHER_SCHEMA, get_spark, kafka_value_frame, read_kafka_json


def write_batch(batch: DataFrame, batch_id: int) -> None:
    """Envoie les agrégats à Kafka et garde aussi une trace dans HDFS."""
    if batch.rdd.isEmpty():
        return
    kafka_value_frame(batch).write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BROKERS).option(
        "topic", "weather_aggregates"
    ).save()
    batch.write.mode("append").json(f"{HDFS_URI}/hdfs-data/weather_aggregates")
    print(f"Batch {batch_id} d'agrégats sauvegardé.")


def main() -> None:
    spark = get_spark("weather-aggregate")
    stream = read_kafka_json(spark, "weather_transformed", TRANSFORMED_WEATHER_SCHEMA).withColumn(
        "event_time", F.to_timestamp("event_time")
    )

    aggregated = (
        stream.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "5 minutes", "1 minute"), "country", "city")
        .agg(
            F.sum(F.when(F.col("wind_alert_level").isin("level_1", "level_2"), 1).otherwise(0)).alias(
                "wind_alerts_level_1_2"
            ),
            F.sum(F.when(F.col("heat_alert_level").isin("level_1", "level_2"), 1).otherwise(0)).alias(
                "heat_alerts_level_1_2"
            ),
            F.avg("temperature").alias("temperature_avg"),
            F.min("temperature").alias("temperature_min"),
            F.max("temperature").alias("temperature_max"),
            F.count("*").alias("events_total"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "country",
            "city",
            "wind_alerts_level_1_2",
            "heat_alerts_level_1_2",
            "temperature_avg",
            "temperature_min",
            "temperature_max",
            "events_total",
        )
    )

    query = (
        aggregated.writeStream.foreachBatch(write_batch)
        .outputMode("update")
        .option("checkpointLocation", "/home/jovyan/work/checkpoints/aggregate")
        .start()
    )
    print("Agrégats glissants démarrés : 5 minutes, pas de 1 minute.")
    query.awaitTermination()


if __name__ == "__main__":
    main()
