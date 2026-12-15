#!/usr/bin/env python3
"""Exercice 7 : consomme les alertes et les range dans HDFS par ville."""

from __future__ import annotations

import argparse
import json

from hdfs import InsecureClient
from hdfs.util import HdfsError
from kafka import KafkaConsumer

from common import DEFAULT_BROKERS, safe_hdfs_part


def is_alert(event: dict[str, object]) -> bool:
    return event.get("wind_alert_level") in {"level_1", "level_2"} or event.get("heat_alert_level") in {
        "level_1",
        "level_2",
    }


def append_json_line(client: InsecureClient, path: str, event: dict[str, object]) -> None:
    client.makedirs(path.rsplit("/", 1)[0])
    line = json.dumps(event, ensure_ascii=False) + "\n"
    try:
        client.write(path, data=line, encoding="utf-8", append=True)
    except HdfsError:
        # Le premier message crée le fichier ; les suivants passent dans append=True.
        client.write(path, data=line, encoding="utf-8", overwrite=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Sauvegarder les alertes Kafka dans HDFS")
    parser.add_argument("--topic", default="weather_transformed")
    parser.add_argument("--bootstrap-servers", default=DEFAULT_BROKERS)
    parser.add_argument("--webhdfs", default="http://namenode:9870")
    parser.add_argument("--group-id", default="hdfs-alert-sink")
    parser.add_argument("--max-messages", type=int, default=0)
    args = parser.parse_args()

    client = InsecureClient(args.webhdfs, user="root")
    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    )
    print("Écoute des alertes. Arrêter avec Ctrl+C.")
    processed = 0
    try:
        for message in consumer:
            event = message.value
            country = safe_hdfs_part(str(event.get("country", "unknown")))
            city = safe_hdfs_part(str(event.get("city", "unknown")))
            base_path = f"/hdfs-data/{country}/{city}"
            # On garde le flux complet pour les graphiques de l'exercice 8.
            append_json_line(client, f"{base_path}/weather_transformed.json", event)
            if is_alert(event):
                append_json_line(client, f"{base_path}/alerts.json", event)
                print(f"Alerte sauvegardée : {base_path}/alerts.json")
            consumer.commit()
            processed += 1
            if args.max_messages and processed >= args.max_messages:
                break
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
