# Projet Big Data - RTE éCO2mix

Analyse du réseau électrique français à partir des données open data RTE (ODRÉ) :
- Stockage brut (Bronze, >= 2 Go) sur **HDFS**
- Traitements batch sur **Spark** (Master + Worker)
- Flux temps réel sur **Kafka** + **Spark Structured Streaming**
- Dashboard interactif (jauges temps réel + graphiques historiques)

## Organisation du repo

- `docker/` & `docker-compose.yml` : stack Docker (HDFS, Spark, Kafka, init)
- `batch/` : jobs Spark batch (Bronze -> Gold)
- `streaming/` : producteur Kafka temps réel + Spark Streaming
- `dashboard/` : interface web de visualisation

## Branches

- `medy` : infra Docker, `init.sh` (téléchargement >= 2 Go -> HDFS), jobs Spark batch
- `nassim` : producteur Kafka temps réel, Spark Streaming, dashboard
