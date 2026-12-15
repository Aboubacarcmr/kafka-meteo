#!/usr/bin/env python3
"""Exercice 9 : récupère dix ans de météo et les envoie dans Kafka."""

from __future__ import annotations

import argparse
import json
from datetime import date

from hdfs import InsecureClient

from common import DEFAULT_BROKERS, make_producer, message_key, safe_hdfs_part
from weather_api import historical_weather, resolve_location


def ten_years_ago(today: date) -> date:
    try:
        return today.replace(year=today.year - 10)
    except ValueError:  # 29 février
        return today.replace(year=today.year - 10, day=28)


def build_events(payload: dict[str, object], location: dict[str, object]) -> list[dict[str, object]]:
    daily = payload["daily"]
    dates = daily["time"]
    events: list[dict[str, object]] = []
    for index, event_date in enumerate(dates):
        events.append(
            {
                "event_time": f"{event_date}T12:00:00Z",
                "date": event_date,
                "city": location["city"],
                "country": location["country"],
                "latitude": location["latitude"],
                "longitude": location["longitude"],
                "temperature": daily["temperature_2m_mean"][index],
                "temperature_max": daily["temperature_2m_max"][index],
                "temperature_min": daily["temperature_2m_min"][index],
                "windspeed": daily["wind_speed_10m_max"][index],
                "precipitation": daily["precipitation_sum"][index],
                "source": "open-meteo-archive",
            }
        )
    return events


def save_directly_to_hdfs(events: list[dict[str, object]], location: dict[str, object], webhdfs: str) -> str:
    country = safe_hdfs_part(str(location["country"]))
    city = safe_hdfs_part(str(location["city"]))
    path = f"/hdfs-data/{country}/{city}/weather_history_raw/history.jsonl"
    client = InsecureClient(webhdfs, user="root")
    client.makedirs(path.rsplit("/", 1)[0])
    content = "".join(json.dumps(event, ensure_ascii=False) + "\n" for event in events)
    client.write(path, data=content, encoding="utf-8", overwrite=True)
    return path


def main() -> None:
    parser = argparse.ArgumentParser(description="Charger un historique Open-Meteo de dix ans dans Kafka")
    parser.add_argument("--city", required=True)
    parser.add_argument("--country", required=True)
    parser.add_argument("--start-date", type=date.fromisoformat)
    parser.add_argument("--end-date", type=date.fromisoformat, default=date.today())
    parser.add_argument("--topic", default="weather_history_raw")
    parser.add_argument("--bootstrap-servers", default=DEFAULT_BROKERS)
    parser.add_argument("--also-write-hdfs", action="store_true", help="Écrit aussi directement dans HDFS")
    parser.add_argument("--webhdfs", default="http://namenode:9870")
    args = parser.parse_args()

    start_date = args.start_date or ten_years_ago(args.end_date)
    if start_date >= args.end_date:
        raise ValueError("La date de début doit être avant la date de fin.")

    location = resolve_location(args.city, args.country)
    payload = historical_weather(location, start_date, args.end_date)
    events = build_events(payload, location)
    producer = make_producer(args.bootstrap_servers)
    try:
        for event in events:
            producer.send(args.topic, key=message_key(event), value=event)
        producer.flush()
    finally:
        producer.close()

    print(f"{len(events)} journées envoyées dans {args.topic} pour {location['city']}.")
    if args.also_write_hdfs:
        print("Historique aussi sauvegardé dans", save_directly_to_hdfs(events, location, args.webhdfs))


if __name__ == "__main__":
    main()
