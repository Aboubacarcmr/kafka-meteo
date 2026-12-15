"""Fonctions communes utilisées par les scripts Kafka du projet."""

from __future__ import annotations

import json
import os
import re
import unicodedata
from datetime import datetime, timezone
from typing import Any, Iterable

from kafka import KafkaProducer


DEFAULT_BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPICS = (
    "weather_stream",
    "weather_transformed",
    "weather_aggregates",
    "weather_history_raw",
    "weather_records",
    "weather_anomalies",
)


def now_iso_utc() -> str:
    """Retourne une date UTC dans un format JSON facile à relire."""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def json_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def make_producer(bootstrap_servers: str = DEFAULT_BROKERS) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=json_bytes,
        key_serializer=lambda value: value.encode("utf-8") if value else None,
        acks="all",
        retries=3,
    )


def message_key(payload: dict[str, Any]) -> str:
    """Même clé pour une ville : Kafka peut donc garder l'ordre local."""
    return f"{payload.get('country', 'unknown')}|{payload.get('city', 'unknown')}"


def safe_hdfs_part(value: str) -> str:
    """Transforme un nom de ville ou de pays en morceau de chemin HDFS sûr."""
    ascii_value = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", ascii_value.strip())
    return cleaned.strip("._") or "unknown"


def selected_topics(extra_topics: Iterable[str] = ()) -> tuple[str, ...]:
    return tuple(dict.fromkeys((*TOPICS, *extra_topics)))
