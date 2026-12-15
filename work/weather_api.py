"""Accès simple à l'API Open-Meteo, sans clé personnelle."""

from __future__ import annotations

from datetime import date
from typing import Any

import requests


GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"


def resolve_location(city: str, country: str | None = None) -> dict[str, Any]:
    """Trouve latitude, longitude et libellés à partir d'une ville."""
    response = requests.get(
        GEOCODING_URL,
        params={"name": city, "count": 10, "language": "fr", "format": "json"},
        timeout=20,
    )
    response.raise_for_status()
    results = response.json().get("results", [])
    if not results:
        raise ValueError(f"Ville introuvable : {city}")

    wanted_country = (country or "").casefold()
    match = next(
        (item for item in results if item.get("country", "").casefold() == wanted_country),
        results[0],
    )
    return {
        "city": match["name"],
        "country": country or match.get("country", "unknown"),
        "latitude": float(match["latitude"]),
        "longitude": float(match["longitude"]),
    }


def current_weather(location: dict[str, Any]) -> dict[str, Any]:
    response = requests.get(
        FORECAST_URL,
        params={
            "latitude": location["latitude"],
            "longitude": location["longitude"],
            "current": "temperature_2m,wind_speed_10m,weather_code",
            "timezone": "UTC",
        },
        timeout=20,
    )
    response.raise_for_status()
    return response.json()


def historical_weather(location: dict[str, Any], start_date: date, end_date: date) -> dict[str, Any]:
    response = requests.get(
        ARCHIVE_URL,
        params={
            "latitude": location["latitude"],
            "longitude": location["longitude"],
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "daily": (
                "temperature_2m_mean,temperature_2m_max,temperature_2m_min,"
                "wind_speed_10m_max,precipitation_sum"
            ),
            "timezone": "UTC",
        },
        timeout=60,
    )
    response.raise_for_status()
    return response.json()
