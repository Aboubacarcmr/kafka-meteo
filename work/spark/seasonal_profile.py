#!/usr/bin/env python3
"""Exercices 11 et 12 : profils saisonniers, validation et enrichissement."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone

from pyspark.sql import functions as F

from spark_common import HDFS_URI, get_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Construire les profils saisonniers depuis l'historique HDFS")
    parser.add_argument("--history-path", default=f"{HDFS_URI}/hdfs-data/weather_history_raw")
    parser.add_argument("--output-path", default=f"{HDFS_URI}/hdfs-data/seasonal_profile_enriched")
    args = parser.parse_args()

    spark = get_spark("seasonal-profile")
    history = (
        spark.read.json(args.history_path)
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("month", F.month("event_time"))
        .withColumn("temperature", F.col("temperature").cast("double"))
        .withColumn("windspeed", F.col("windspeed").cast("double"))
        .where(F.col("month").isNotNull())
    )

    profile = (
        history.groupBy("country", "city", "month")
        .agg(
            F.avg("temperature").alias("temp_mean"),
            F.avg("windspeed").alias("wind_mean"),
            F.stddev_pop("temperature").alias("temp_std"),
            F.stddev_pop("windspeed").alias("wind_std"),
            F.min("temperature").alias("temp_min"),
            F.max("temperature").alias("temp_max"),
            F.min("windspeed").alias("wind_min"),
            F.max("windspeed").alias("wind_max"),
            F.avg(
                F.when((F.col("temperature") >= 25) | (F.col("windspeed") >= 10), F.lit(1.0)).otherwise(F.lit(0.0))
            ).alias("alert_probability"),
            F.expr("percentile_approx(temperature, 0.25, 10000)").alias("temp_q25"),
            F.expr("percentile_approx(temperature, 0.5, 10000)").alias("temp_median"),
            F.expr("percentile_approx(temperature, 0.75, 10000)").alias("temp_q75"),
            F.expr("percentile_approx(windspeed, 0.25, 10000)").alias("wind_q25"),
            F.expr("percentile_approx(windspeed, 0.5, 10000)").alias("wind_median"),
            F.expr("percentile_approx(windspeed, 0.75, 10000)").alias("wind_q75"),
        )
    )

    coverage = profile.groupBy("country", "city").agg(F.count("*").alias("months_found"))
    version = datetime.now(timezone.utc).year
    enriched = (
        profile.join(coverage, on=["country", "city"], how="inner")
        .withColumn("missing_months", F.lit(12) - F.col("months_found"))
        .withColumn("is_complete_profile", F.col("months_found") == 12)
        .withColumn(
            "is_realistic",
            F.col("temp_mean").between(-50, 60)
            & F.col("temp_min").between(-50, 60)
            & F.col("temp_max").between(-50, 60)
            & F.col("wind_mean").between(0, 60)
            & F.col("wind_min").between(0, 60)
            & F.col("wind_max").between(0, 60),
        )
        .withColumn(
            "validation_status",
            F.when(~F.col("is_complete_profile"), F.lit("incomplete"))
            .when(~F.col("is_realistic"), F.lit("out_of_range"))
            .otherwise(F.lit("valid")),
        )
        .withColumn("profile_year", F.lit(version))
    )

    enriched.write.mode("overwrite").partitionBy("country", "city", "profile_year").json(args.output_path)
    enriched.orderBy("country", "city", "month").show(100, truncate=False)


if __name__ == "__main__":
    main()
