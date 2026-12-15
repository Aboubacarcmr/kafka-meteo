#!/usr/bin/env python3
"""Exercice 13 : compare le flux temps réel au profil saisonnier historique."""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark_common import HDFS_URI, KAFKA_BROKERS, TRANSFORMED_WEATHER_SCHEMA, get_spark, kafka_value_frame, read_kafka_json


def write_anomalies(batch: DataFrame, batch_id: int, output_path: str) -> None:
    anomalies = batch.where(F.col("is_anomaly"))
    if anomalies.rdd.isEmpty():
        return
    kafka_value_frame(anomalies).write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BROKERS).option(
        "topic", "weather_anomalies"
    ).save()
    anomalies.write.mode("append").partitionBy("country", "city", "year", "month").json(output_path)
    print(f"Batch {batch_id} : anomalies sauvegardées.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Détecter les anomalies météo en streaming")
    parser.add_argument("--profile-path", default=f"{HDFS_URI}/hdfs-data/seasonal_profile_enriched")
    parser.add_argument("--output-path", default=f"{HDFS_URI}/hdfs-data/anomalies")
    args = parser.parse_args()

    spark = get_spark("weather-anomalies")
    profile = (
        spark.read.json(args.profile_path)
        .where(F.col("is_complete_profile") & F.col("is_realistic"))
        .select(
            "country",
            "city",
            "month",
            "temp_mean",
            "wind_mean",
            "wind_std",
            "alert_probability",
        )
    )
    realtime = (
        read_kafka_json(spark, "weather_transformed", TRANSFORMED_WEATHER_SCHEMA)
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("month", F.month("event_time"))
        .withColumn("year", F.year("event_time"))
        .drop("kafka_timestamp")
    )

    joined = realtime.join(profile, on=["country", "city", "month"], how="inner")
    anomaly_type = F.concat_ws(
        ",",
        F.when(F.abs(F.col("temperature") - F.col("temp_mean")) > 5, F.lit("temperature")),
        F.when(F.col("windspeed") > F.col("wind_mean") + 2 * F.coalesce(F.col("wind_std"), F.lit(0.0)), F.lit("wind")),
        F.when(
            (F.col("wind_alert_level").isin("level_1", "level_2") | F.col("heat_alert_level").isin("level_1", "level_2"))
            & (F.col("alert_probability") < 0.20),
            F.lit("unexpected_alert"),
        ),
    )
    result = (
        joined.withColumn("anomaly_type", anomaly_type)
        .withColumn("is_anomaly", F.length("anomaly_type") > 0)
        .withColumn("observed_temperature", F.col("temperature"))
        .withColumn("expected_temperature", F.col("temp_mean"))
        .withColumn("observed_windspeed", F.col("windspeed"))
        .withColumn("expected_windspeed", F.col("wind_mean"))
    )

    query = (
        result.writeStream.foreachBatch(lambda batch, batch_id: write_anomalies(batch, batch_id, args.output_path))
        .outputMode("append")
        .option("checkpointLocation", "/home/jovyan/work/checkpoints/anomalies")
        .start()
    )
    print("Détection d'anomalies démarrée : weather_transformed -> weather_anomalies")
    query.awaitTermination()


if __name__ == "__main__":
    main()
