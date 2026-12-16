import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.utils import AnalysisException

KAFKA = os.getenv("KAFKA", "kafka:9092")
HDFS = os.getenv("HDFS", "hdfs://namenode:9000")
CHECKPOINTS = os.getenv("CHECKPOINTS", f"{HDFS}/checkpoints/rte")

# seuils d'alerte
SEUIL_CONSO_VIGILANCE = 70000     # MW, national
SEUIL_CONSO_ALERTE = 80000
SEUIL_CO2 = 50                    # g/kWh
SEUIL_RENOUVELABLE = 15           # % de la production
SEUIL_ECART_PREVISION = 3         # % entre réalisé et prévision du jour
SEUIL_ECART_TYPE = 2              # écarts-types par rapport au profil historique

spark = (SparkSession.builder
         .appName("rte_alerts_streaming")
         .config("spark.cores.max", "1")
         # quelques milliers de messages par jour : 4 partitions suffisent (200 par défaut)
         .config("spark.sql.shuffle.partitions", "4")
         # même fuseau que l'historique RTE (heures locales)
         .config("spark.sql.session.timeZone", "Europe/Paris")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

champs = ["consommation", "prevision_j", "prevision_j1", "nucleaire", "eolien", "solaire", "hydraulique",
          "bioenergies", "thermique", "gaz", "fioul", "charbon", "pompage", "ech_physiques", "taux_co2"]
schema = T.StructType(
    [T.StructField("niveau", T.StringType()),
     T.StructField("zone", T.StringType()),
     T.StructField("code_region", T.StringType()),
     T.StructField("date_heure", T.StringType())]
    + [T.StructField(c, T.DoubleType()) for c in champs])

mesures = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", "rte_realtime")
           .option("startingOffsets", "earliest")
           .load()
           .select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
           .select("m.*")
           .withColumn("date_heure", F.to_timestamp("date_heure"))
           # une mesure toutes les 15 min : 30 min de retard toléré avant de clore une fenêtre
           .withWatermark("date_heure", "30 minutes")
           .dropDuplicates(["niveau", "zone", "date_heure"]))

renouvelable = F.coalesce(F.col("eolien"), F.lit(0)) + F.coalesce(F.col("solaire"), F.lit(0)) \
    + F.coalesce(F.col("hydraulique"), F.lit(0)) + F.coalesce(F.col("bioenergies"), F.lit(0))
production = renouvelable + F.coalesce(F.col("nucleaire"), F.lit(0)) + F.coalesce(F.col("thermique"), F.lit(0))

indicateurs = (mesures
               .withColumn("production", production)
               .withColumn("part_renouvelable", F.round(renouvelable / production * 100, 1))
               .withColumn("part_bas_carbone",
                           F.round((renouvelable + F.coalesce(F.col("nucleaire"), F.lit(0))) / production * 100, 1))
               .withColumn("ecart_prevision_pct",
                           F.round((F.col("consommation") - F.col("prevision_j")) / F.col("prevision_j") * 100, 2))
               .withColumn("statut_echanges",
                           F.when(F.col("ech_physiques") > 0, "importateur").otherwise("exportateur"))
               .withColumn("niveau_conso",
                           F.when(F.col("niveau") != "national", None)
                            .when(F.col("consommation") >= SEUIL_CONSO_ALERTE, "alerte")
                            .when(F.col("consommation") >= SEUIL_CONSO_VIGILANCE, "vigilance")
                            .otherwise("normal")))

# profil historique (job batch/profil_reference.py), lu une fois au démarrage
try:
    reference = (spark.read.parquet(f"{HDFS}/gold/rte/profil_reference")
                 .select("mois", "type_jour", "heure",
                         F.col("conso_moy").alias("conso_reference"),
                         F.col("conso_std").alias("conso_reference_std")))
except AnalysisException:
    print("profil_reference absent : lancer batch/profil_reference.py puis relancer ce job", flush=True)
    reference = None

indicateurs = (indicateurs
               .withColumn("mois", F.month("date_heure"))
               .withColumn("type_jour", F.when(F.dayofweek("date_heure") == 1, "dimanche")
                                         .when(F.dayofweek("date_heure") == 7, "samedi")
                                         .otherwise("semaine"))
               .withColumn("heure", F.hour("date_heure")))

if reference is not None:
    # jointure flux / table statique : seules les mesures nationales ont une référence
    indicateurs = indicateurs.join(F.broadcast(reference), ["mois", "type_jour", "heure"], "left")
    hors_france = F.col("niveau") != "national"
    indicateurs = (indicateurs
                   .withColumn("conso_reference", F.when(hors_france, None).otherwise(F.col("conso_reference")))
                   .withColumn("conso_reference_std", F.when(hors_france, None).otherwise(F.col("conso_reference_std"))))
else:
    indicateurs = (indicateurs
                   .withColumn("conso_reference", F.lit(None).cast("double"))
                   .withColumn("conso_reference_std", F.lit(None).cast("double")))

indicateurs = (indicateurs
               .withColumn("ecart_reference_pct",
                           F.round((F.col("consommation") - F.col("conso_reference")) / F.col("conso_reference") * 100, 1))
               .withColumn("score_z",
                           F.round((F.col("consommation") - F.col("conso_reference")) / F.col("conso_reference_std"), 2)))

alertes = F.array_compact(F.array(
    F.when(F.col("niveau_conso") == "alerte", F.lit("pic_consommation")),
    F.when(F.col("niveau_conso") == "vigilance", F.lit("conso_elevee")),
    F.when(F.col("taux_co2") > SEUIL_CO2, F.lit("co2_eleve")),
    F.when((F.col("niveau") == "national") & (F.col("part_renouvelable") < SEUIL_RENOUVELABLE),
           F.lit("faible_renouvelable")),
    F.when(F.abs(F.col("ecart_prevision_pct")) > SEUIL_ECART_PREVISION, F.lit("ecart_prevision")),
    F.when(F.abs(F.col("score_z")) > SEUIL_ECART_TYPE, F.lit("conso_anormale")),
))

resultat = (indicateurs
            .withColumn("alertes", alertes)
            .withColumn("nb_alertes", F.size("alertes"))
            .withColumn("jour", F.to_date("date_heure")))

# 1) topic rte_alerts pour le dashboard
vers_kafka = (resultat
              .select(F.col("zone").alias("key"), F.to_json(F.struct(*[c for c in resultat.columns if c != "jour"])).alias("value"))
              .writeStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA)
              .option("topic", "rte_alerts")
              .option("checkpointLocation", f"{CHECKPOINTS}/kafka")
              .start())

# 2) historique temps réel dans HDFS (couche silver)
vers_hdfs = (resultat.writeStream
             .format("json")
             .partitionBy("niveau", "jour")
             .option("path", f"{HDFS}/silver/rte/realtime")
             .option("checkpointLocation", f"{CHECKPOINTS}/hdfs")
             .trigger(processingTime="1 minute")
             .start())

# 3) agrégats nationaux sur une fenêtre glissante d'1 h, recalculée toutes les 15 min
agregats = (resultat
            .filter(F.col("niveau") == "national")
            .groupBy(F.window("date_heure", "1 hour", "15 minutes"))
            .agg(F.round(F.avg("consommation"), 0).alias("conso_moy"),
                 F.max("consommation").alias("conso_max"),
                 F.round(F.avg("taux_co2"), 1).alias("co2_moy"),
                 F.round(F.avg("part_renouvelable"), 1).alias("part_renouvelable_moy"),
                 F.count("*").alias("nb_mesures"),
                 F.sum("nb_alertes").alias("nb_alertes"))
            .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"), "*")
            .drop("window"))

vers_kafka_agregats = (agregats
                       .select(F.to_json(F.struct("*")).alias("value"))
                       .writeStream.format("kafka")
                       .outputMode("append")
                       .option("kafka.bootstrap.servers", KAFKA)
                       .option("topic", "rte_agregats")
                       .option("checkpointLocation", f"{CHECKPOINTS}/agregats_kafka")
                       .start())

vers_hdfs_agregats = (agregats.writeStream
                      .format("json")
                      .outputMode("append")
                      .option("path", f"{HDFS}/silver/rte/agregats_horaires")
                      .option("checkpointLocation", f"{CHECKPOINTS}/agregats_hdfs")
                      .trigger(processingTime="1 minute")
                      .start())

spark.streams.awaitAnyTermination()
