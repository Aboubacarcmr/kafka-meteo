# Projet Kafka - Météo

Dans ce projet, je mets en place une chaîne de données météo : un producteur récupère les informations d'Open-Meteo, Kafka transporte les messages, Spark les transforme et HDFS conserve les données. Un petit dashboard Streamlit permet ensuite de les visualiser.

Le projet couvre les exercices du TP : production/consommation Kafka, alertes en temps réel, agrégats, historique sur dix ans, records, profils saisonniers et anomalies.

## Démarrer

```bash
docker compose up -d --build
```

Les interfaces sont disponibles ici :

- JupyterLab : `http://localhost:8888`
- Master Spark : `http://localhost:8080`
- HDFS : `http://localhost:9870`
- Dashboard : `http://localhost:8501`

## Lancer le pipeline

Les commandes suivantes sont à lancer depuis le terminal du projet.

```bash
# Créer les topics puis envoyer un premier message
docker compose exec pyspark-notebook python /home/jovyan/work/scripts/create_topics.py
docker compose exec pyspark-notebook python /home/jovyan/work/scripts/send_static.py

# Lire un topic
docker compose exec pyspark-notebook python /home/jovyan/work/scripts/consume_topic.py weather_stream --from-beginning

# Démarrer les traitements Spark (un terminal par commande)
docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/transform_stream.py
docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/aggregate_stream.py
docker compose exec pyspark-notebook python /home/jovyan/work/scripts/hdfs_sink.py

# Produire la météo de Paris toutes les minutes
docker compose exec pyspark-notebook python /home/jovyan/work/scripts/current_weather.py --city Paris --country France --interval 60
```

Pour l'historique, lancer d'abord `history_to_hdfs.py`, puis `historical_weather.py`. Les jobs `records_job.py`, `seasonal_profile.py` et `anomaly_stream.py` complètent la partie batch/speed.

```bash
docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/history_to_hdfs.py
docker compose exec pyspark-notebook python /home/jovyan/work/scripts/historical_weather.py --city Paris --country France
docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/records_job.py
docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/seasonal_profile.py
docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/anomaly_stream.py
```

Les scripts et les checkpoints sont dans `work/`. Pour arrêter les services :

```bash
docker compose down
```
