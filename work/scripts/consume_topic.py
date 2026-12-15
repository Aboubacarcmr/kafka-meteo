#!/usr/bin/env python3
"""Exercice 2 : lit et affiche un topic Kafka en temps réel."""

from __future__ import annotations

import argparse
import json

from kafka import KafkaConsumer

from common import DEFAULT_BROKERS


def decode(value: bytes) -> object:
    try:
        return json.loads(value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return value.decode("utf-8", errors="replace")


def main() -> None:
    parser = argparse.ArgumentParser(description="Consommer un topic Kafka")
    parser.add_argument("topic", help="Nom du topic à lire")
    parser.add_argument("--bootstrap-servers", default=DEFAULT_BROKERS)
    parser.add_argument("--group-id", default=None)
    parser.add_argument("--from-beginning", action="store_true", help="Lire aussi les anciens messages")
    parser.add_argument("--max-messages", type=int, default=0, help="0 = lecture sans fin")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id or f"console-{args.topic}",
        auto_offset_reset="earliest" if args.from_beginning else "latest",
        enable_auto_commit=True,
    )
    print(f"Écoute de {args.topic}. Arrêter avec Ctrl+C.")
    received = 0
    try:
        for message in consumer:
            print(json.dumps(decode(message.value), ensure_ascii=False, indent=2))
            received += 1
            if args.max_messages and received >= args.max_messages:
                break
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
