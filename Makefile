.PHONY: up down topics static producer consumer transform aggregate sink history-ingest records profile anomalies

up:
	docker compose up -d --build

down:
	docker compose down

topics:
	docker compose exec pyspark-notebook python /home/jovyan/work/scripts/create_topics.py

static:
	docker compose exec pyspark-notebook python /home/jovyan/work/scripts/send_static.py

producer:
	docker compose exec pyspark-notebook python /home/jovyan/work/scripts/current_weather.py --city Paris --country France --interval 60

consumer:
	docker compose exec pyspark-notebook python /home/jovyan/work/scripts/consume_topic.py weather_stream --from-beginning

transform:
	docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/transform_stream.py

aggregate:
	docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/aggregate_stream.py

sink:
	docker compose exec pyspark-notebook python /home/jovyan/work/scripts/hdfs_sink.py

history-ingest:
	docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/history_to_hdfs.py

records:
	docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/records_job.py

profile:
	docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/seasonal_profile.py

anomalies:
	docker compose exec pyspark-notebook spark-submit --master spark://spark-master:7077 /home/jovyan/work/spark/anomaly_stream.py
