"""Profil de référence de la consommation nationale, utilisé par le streaming pour repérer
les valeurs anormales : moyenne et écart-type par (mois, type de jour, heure)."""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

MASTER = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
HDFS = os.getenv("HDFS", "hdfs://namenode:9000")
ANNEE_DEBUT = int(os.getenv("ANNEE_DEBUT", "2021"))    # 5 dernières années complètes
ANNEE_FIN = int(os.getenv("ANNEE_FIN", "2025"))

spark = (SparkSession.builder
         .appName("batch_profil_reference")
         .master(MASTER)
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

brut = spark.read.csv(f"{HDFS}/bronze/rte/eco2mix-national-cons-def.csv", header=True, sep=";")
brut = brut.toDF(*[c.lstrip("﻿") for c in brut.columns])

# date et heure sont en heure locale (Paris), comme le temps réel une fois converti
national = (brut
            .select(F.to_date("date").alias("date"),
                    F.substring("heure", 1, 2).cast("int").alias("heure"),
                    F.col("consommation").cast("double").alias("consommation"),
                    F.col("taux_co2").cast("double").alias("taux_co2"))
            .filter(F.col("consommation").isNotNull())
            .filter(F.year("date").between(ANNEE_DEBUT, ANNEE_FIN))
            .withColumn("mois", F.month("date"))
            .withColumn("type_jour", F.when(F.dayofweek("date") == 1, "dimanche")
                                      .when(F.dayofweek("date") == 7, "samedi")
                                      .otherwise("semaine")))

profil = (national
          .groupBy("mois", "type_jour", "heure")
          .agg(F.round(F.avg("consommation"), 0).alias("conso_moy"),
               F.round(F.stddev("consommation"), 0).alias("conso_std"),
               F.round(F.avg("taux_co2"), 1).alias("co2_moy"),
               F.count("*").alias("nb_mesures"))
          .orderBy("mois", "type_jour", "heure"))

print(f"profil_reference : {profil.count()} lignes (12 mois x 3 types de jour x 24 h attendues = 864)")
profil.filter((F.col("mois") == 1) & (F.col("type_jour") == "semaine")).show(24)

profil.coalesce(1).write.mode("overwrite").parquet(f"{HDFS}/gold/rte/profil_reference")
spark.stop()
