"""Utilitaires communs aux jobs Spark du projet météo."""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


KAFKA_BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:9000")

RAW_WEATHER_SCHEMA = StructType(
    [
        StructField("event_time", StringType()),
        StructField("ingested_at", StringType()),
        StructField("date", StringType()),
        StructField("city", StringType()),
        StructField("country", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("temperature", DoubleType()),
        StructField("temperature_max", DoubleType()),
        StructField("temperature_min", DoubleType()),
        StructField("windspeed", DoubleType()),
        StructField("precipitation", DoubleType()),
        StructField("weather_code", IntegerType()),
        StructField("source", StringType()),
    ]
)

TRANSFORMED_WEATHER_SCHEMA = StructType(
    RAW_WEATHER_SCHEMA.fields
    + [
        StructField("wind_alert_level", StringType()),
        StructField("heat_alert_level", StringType()),
    ]
)


def get_spark(app_name: str) -> SparkSession:
    """Crée une session explicitement reliée au spark-master du compose."""
    return (
        SparkSession.builder.appName(app_name)
        .master(SPARK_MASTER)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def read_kafka_json(spark: SparkSession, topic: str, schema: StructType) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
        .select(F.col("timestamp").alias("kafka_timestamp"), F.col("value").cast("string").alias("value"))
        .select(F.from_json("value", schema).alias("data"), "kafka_timestamp")
        .where(F.col("data").isNotNull())
        .select("data.*", "kafka_timestamp")
    )


def kafka_value_frame(frame: DataFrame) -> DataFrame:
    """Prépare un DataFrame pour le sink Kafka (key/value en chaînes)."""
    return frame.select(
        F.concat_ws("|", F.col("country"), F.col("city")).cast("string").alias("key"),
        F.to_json(F.struct(*[F.col(column) for column in frame.columns])).alias("value"),
    )
