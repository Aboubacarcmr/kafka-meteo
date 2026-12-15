"""Exercice 13 : interface simple de consultation des données météo stockées dans HDFS."""

from __future__ import annotations

import json
from collections.abc import Iterator

import pandas as pd
import plotly.express as px
import streamlit as st
from hdfs import InsecureClient


WEBHDFS = "http://namenode:9870"


def hdfs_files(client: InsecureClient, path: str) -> Iterator[str]:
    """Parcourt les fichiers HDFS sans dépendre de la structure exacte des partitions."""
    try:
        entries = client.list(path, status=True)
    except Exception:
        return
    for name, status in entries:
        child = f"{path.rstrip('/')}/{name}"
        if status["type"] == "DIRECTORY":
            yield from hdfs_files(client, child)
        else:
            yield child


@st.cache_data(ttl=30, show_spinner=False)
def read_json_lines(path: str, suffix: str | None = None) -> list[dict[str, object]]:
    client = InsecureClient(WEBHDFS, user="root")
    rows: list[dict[str, object]] = []
    for file_path in hdfs_files(client, path):
        if suffix and not file_path.endswith(suffix):
            continue
        try:
            with client.read(file_path, encoding="utf-8") as reader:
                for line in reader:
                    line = line.strip()
                    if line:
                        rows.append(json.loads(line))
        except (OSError, ValueError, UnicodeDecodeError):
            continue
    return rows


def show_empty(message: str) -> None:
    st.info(message)


st.set_page_config(page_title="Météo Kafka", page_icon="☁️", layout="wide")
st.title("Météo - Kafka, Spark et HDFS")
st.caption("Les graphiques se mettent à jour à partir des fichiers produits par le pipeline.")

tab_live, tab_alerts, tab_records, tab_anomalies = st.tabs(
    ["Flux météo", "Alertes", "Records", "Anomalies"]
)

with tab_live:
    events = pd.DataFrame(read_json_lines("/hdfs-data", suffix="weather_transformed.json"))
    if events.empty:
        show_empty("Aucune donnée sauvegardée pour le moment. Lance le producteur et le hdfs_sink.")
    else:
        events["event_time"] = pd.to_datetime(events["event_time"], errors="coerce", utc=True)
        city = st.selectbox("Ville", sorted(events["city"].dropna().unique()), key="live_city")
        selected = events[events["city"] == city].sort_values("event_time")
        left, right = st.columns(2)
        left.plotly_chart(px.line(selected, x="event_time", y="temperature", title="Température (°C)"), use_container_width=True)
        right.plotly_chart(px.line(selected, x="event_time", y="windspeed", title="Vitesse du vent (m/s)"), use_container_width=True)
        if "weather_code" in selected.columns:
            frequent_code = selected.groupby("country", as_index=False)["weather_code"].agg(
                lambda values: values.mode().iloc[0] if not values.mode().empty else None
            )
            st.plotly_chart(
                px.bar(frequent_code, x="country", y="weather_code", title="Code météo le plus fréquent par pays"),
                use_container_width=True,
            )
        st.dataframe(selected.sort_values("event_time", ascending=False), use_container_width=True)

with tab_alerts:
    alerts = pd.DataFrame(read_json_lines("/hdfs-data", suffix="alerts.json"))
    if alerts.empty:
        show_empty("Les alertes level_1 et level_2 apparaîtront ici.")
    else:
        levels = alerts.melt(
            id_vars=[column for column in ["country", "city"] if column in alerts.columns],
            value_vars=[column for column in ["wind_alert_level", "heat_alert_level"] if column in alerts.columns],
            var_name="type",
            value_name="niveau",
        )
        levels = levels[levels["niveau"].isin(["level_1", "level_2"])]
        st.plotly_chart(
            px.histogram(levels, x="niveau", color="type", barmode="group", title="Nombre d'alertes par niveau"),
            use_container_width=True,
        )

with tab_records:
    records = pd.DataFrame(read_json_lines("/hdfs-data/weather_records"))
    if records.empty:
        show_empty("Les records seront visibles après l'exécution de records_job.py.")
    else:
        st.dataframe(records.sort_values(["country", "city", "record_type"]), use_container_width=True)

with tab_anomalies:
    anomalies = pd.DataFrame(read_json_lines("/hdfs-data/anomalies"))
    if anomalies.empty:
        show_empty("Les anomalies apparaîtront après l'exécution de anomaly_stream.py.")
    else:
        st.dataframe(anomalies.sort_values("event_time", ascending=False), use_container_width=True)
