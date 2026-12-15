#!/usr/bin/env python3
"""Exercice 1 : crée les topics nécessaires au TP."""

from __future__ import annotations

import argparse

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from common import DEFAULT_BROKERS, selected_topics


def main() -> None:
    parser = argparse.ArgumentParser(description="Créer les topics Kafka du projet météo")
    parser.add_argument("--bootstrap-servers", default=DEFAULT_BROKERS)
    parser.add_argument("--partitions", type=int, default=3)
    args = parser.parse_args()

    admin = KafkaAdminClient(bootstrap_servers=args.bootstrap_servers, client_id="meteo-topic-setup")
    existing = set(admin.list_topics())
    missing = [topic for topic in selected_topics() if topic not in existing]
    if not missing:
        print("Tous les topics existent déjà.")
        admin.close()
        return

    try:
        admin.create_topics(
            [NewTopic(name=topic, num_partitions=args.partitions, replication_factor=1) for topic in missing]
        )
        print("Topics créés :", ", ".join(missing))
    except TopicAlreadyExistsError:
        print("Un topic a été créé entre-temps. Relance la commande si besoin.")
    finally:
        admin.close()


if __name__ == "__main__":
    main()
