#!/usr/bin/env python3
"""Exercice 1 : envoie le message statique demandé dans l'énoncé."""

from __future__ import annotations

import argparse

from common import DEFAULT_BROKERS, make_producer


def main() -> None:
    parser = argparse.ArgumentParser(description="Envoyer un message de test Kafka")
    parser.add_argument("--topic", default="weather_stream")
    parser.add_argument("--bootstrap-servers", default=DEFAULT_BROKERS)
    args = parser.parse_args()

    producer = make_producer(args.bootstrap_servers)
    producer.send(args.topic, {"msg": "Hello Kafka"}).get(timeout=15)
    producer.flush()
    producer.close()
    print(f'Message {{"msg": "Hello Kafka"}} envoyé dans {args.topic}.')


if __name__ == "__main__":
    main()
