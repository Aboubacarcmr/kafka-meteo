#!/usr/bin/env python3
"""Exercices 3 et 6 : producteur de météo courante Open-Meteo."""

from __future__ import annotations

import argparse
import time

from common import DEFAULT_BROKERS, make_producer, message_key, now_iso_utc
from weather_api import current_weather, resolve_location


def build_location(args: argparse.Namespace) -> dict[str, object]:
    if (args.latitude is None) != (args.longitude is None):
        raise ValueError("Il faut donner latitude et longitude ensemble.")
    if args.latitude is not None:
        if not args.city or not args.country:
            raise ValueError("Avec des coordonnées, --city et --country restent nécessaires.")
        return {
            "city": args.city,
            "country": args.country,
            "latitude": args.latitude,
            "longitude": args.longitude,
        }
    if not args.city:
        raise ValueError("Donne une ville avec --city ou des coordonnées.")
    return resolve_location(args.city, args.country)


def make_event(location: dict[str, object]) -> dict[str, object]:
    response = current_weather(location)
    current = response["current"]
    return {
        "event_time": f"{current['time']}Z" if not str(current["time"]).endswith("Z") else current["time"],
        "ingested_at": now_iso_utc(),
        "city": location["city"],
        "country": location["country"],
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "temperature": current["temperature_2m"],
        "windspeed": current["wind_speed_10m"],
        "weather_code": current["weather_code"],
        "source": "open-meteo-current",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Envoyer la météo actuelle dans Kafka")
    parser.add_argument("--city", help="Ville recherchée par Open-Meteo")
    parser.add_argument("--country", help="Pays de la ville")
    parser.add_argument("--latitude", type=float)
    parser.add_argument("--longitude", type=float)
    parser.add_argument("--topic", default="weather_stream")
    parser.add_argument("--bootstrap-servers", default=DEFAULT_BROKERS)
    parser.add_argument("--interval", type=int, default=60, help="Temps entre deux relevés, en secondes")
    parser.add_argument("--once", action="store_true", help="N'envoie qu'un seul relevé")
    args = parser.parse_args()

    location = build_location(args)
    producer = make_producer(args.bootstrap_servers)
    print(f"Production météo : {location['city']}, {location['country']}")
    try:
        while True:
            event = make_event(location)
            metadata = producer.send(args.topic, key=message_key(event), value=event).get(timeout=20)
            print(f"Envoyé dans {metadata.topic} partition {metadata.partition} : {event}")
            if args.once:
                break
            time.sleep(max(args.interval, 1))
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
