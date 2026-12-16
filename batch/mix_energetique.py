import os
from pyspark.sql import SparkSession, functions as F

MASTER = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
HDFS = os.getenv("HDFS", "hdfs://namenode:9000")
BRONZE = f"{HDFS}/bronze/rte"
GOLD = f"{HDFS}/gold/rte"

spark = (
    SparkSession.builder
    .appName("batch_mix_energetique")
    .master(MASTER)
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def clean_columns(df):
    for c in df.columns:
        clean = c.lstrip("\ufeff")
        if clean != c:
            df = df.withColumnRenamed(c, clean)
    return df


# 1) Lecture du mix national consolide depuis HDFS Bronze
nat_raw = clean_columns(
    spark.read.csv(f"{BRONZE}/eco2mix-national-cons-def.csv", header=True, sep=";")
)

num_cols = [
    "consommation", "fioul", "charbon", "gaz", "nucleaire", "eolien", "solaire",
    "hydraulique", "bioenergies", "ech_physiques", "taux_co2",
    "ech_comm_angleterre", "ech_comm_espagne", "ech_comm_italie",
    "ech_comm_suisse", "ech_comm_allemagne_belgique",
]

nat = nat_raw
for c in num_cols:
    nat = nat.withColumn(c, F.col(c).cast("double"))

nat = (
    nat.filter(F.col("consommation").isNotNull() & F.col("date").isNotNull())
       .withColumn("annee", F.substring("date", 1, 4).cast("int"))
       .withColumn("annee_mois", F.substring("date", 1, 7))
       .withColumn("thermique", F.coalesce("fioul", F.lit(0.0)) + F.coalesce("charbon", F.lit(0.0)) + F.coalesce("gaz", F.lit(0.0)))
       .withColumn("renouvelable", F.coalesce("eolien", F.lit(0.0)) + F.coalesce("solaire", F.lit(0.0))
                   + F.coalesce("hydraulique", F.lit(0.0)) + F.coalesce("bioenergies", F.lit(0.0)))
       .withColumn("production", F.coalesce("nucleaire", F.lit(0.0)) + F.col("renouvelable") + F.col("thermique"))
       .filter(F.col("production") > 0)
       .withColumn("part_renouvelable_pct", F.col("renouvelable") / F.col("production") * 100.0)
       .withColumn("part_bas_carbone_pct", (F.col("renouvelable") + F.coalesce("nucleaire", F.lit(0.0))) / F.col("production") * 100.0)
       .cache()
)

print(f"Lignes nationales valides : {nat.count()}")

# 2) Mix national annuel -> Gold
mix_annuel = (
    nat.groupBy("annee")
       .agg(
           F.round(F.avg("consommation"), 1).alias("consommation_moy_mw"),
           F.round(F.max("consommation"), 1).alias("consommation_max_mw"),
           F.round(F.avg("nucleaire"), 1).alias("nucleaire_mw"),
           F.round(F.avg("hydraulique"), 1).alias("hydraulique_mw"),
           F.round(F.avg("eolien"), 1).alias("eolien_mw"),
           F.round(F.avg("solaire"), 1).alias("solaire_mw"),
           F.round(F.avg("bioenergies"), 1).alias("bioenergies_mw"),
           F.round(F.avg("thermique"), 1).alias("thermique_mw"),
           F.round(F.avg("part_renouvelable_pct"), 2).alias("part_renouvelable_pct"),
           F.round(F.avg("part_bas_carbone_pct"), 2).alias("part_bas_carbone_pct"),
           F.round(F.avg("taux_co2"), 2).alias("taux_co2_moy"),
           F.round(F.avg("ech_physiques"), 1).alias("solde_echanges_mw"),
       )
       .orderBy("annee")
)
mix_annuel.show(20, truncate=False)
mix_annuel.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/mix_national_annuel")

# 3) Mix national mensuel -> Gold
mix_mensuel = (
    nat.groupBy("annee_mois")
       .agg(
           F.round(F.avg("consommation"), 1).alias("consommation_moy_mw"),
           F.round(F.avg("nucleaire"), 1).alias("nucleaire_mw"),
           F.round(F.avg("hydraulique"), 1).alias("hydraulique_mw"),
           F.round(F.avg("eolien"), 1).alias("eolien_mw"),
           F.round(F.avg("solaire"), 1).alias("solaire_mw"),
           F.round(F.avg("bioenergies"), 1).alias("bioenergies_mw"),
           F.round(F.avg("thermique"), 1).alias("thermique_mw"),
           F.round(F.avg("part_renouvelable_pct"), 2).alias("part_renouvelable_pct"),
           F.round(F.avg("part_bas_carbone_pct"), 2).alias("part_bas_carbone_pct"),
           F.round(F.avg("taux_co2"), 2).alias("taux_co2_moy"),
       )
       .orderBy("annee_mois")
)
mix_mensuel.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/mix_national_mensuel")
print(f"mix_national_mensuel : {mix_mensuel.count()} mois ecrits")

# 4) Echanges frontaliers annuels -> Gold
echanges = (
    nat.groupBy("annee")
       .agg(
           F.round(F.avg("ech_comm_angleterre"), 1).alias("angleterre_mw"),
           F.round(F.avg("ech_comm_espagne"), 1).alias("espagne_mw"),
           F.round(F.avg("ech_comm_italie"), 1).alias("italie_mw"),
           F.round(F.avg("ech_comm_suisse"), 1).alias("suisse_mw"),
           F.round(F.avg("ech_comm_allemagne_belgique"), 1).alias("allemagne_belgique_mw"),
           F.round(F.avg("ech_physiques"), 1).alias("solde_physique_mw"),
       )
       .orderBy("annee")
)
echanges.show(20, truncate=False)
echanges.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/echanges_frontaliers_annuel")

# 5) Congestion des interconnexions CWE (gros fichiers monitoring ~1,2 Go) -> Gold
cwe = clean_columns(
    spark.read.csv(f"{BRONZE}/monitoring-capacites-echanges-cwe*.csv", header=True, sep=";")
)
print(f"Lignes monitoring CWE : {cwe.count()}")

interco = (
    cwe.filter(F.col("nom_de_la_cnec").isNotNull())
       .groupBy("nom_de_la_cnec")
       .agg(
           F.count("*").alias("nb_observations"),
           F.sum(F.when(F.upper(F.col("cnec_limitante")) == "OUI", 1).otherwise(0)).alias("nb_limitante"),
       )
       .withColumn("taux_congestion_pct", F.round(F.col("nb_limitante") / F.col("nb_observations") * 100.0, 2))
       .orderBy(F.desc("nb_limitante"))
       .limit(30)
)
interco.show(10, truncate=False)
interco.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/interconnexions_limitantes")

spark.stop()
print("Termine : tables Gold ecrites dans /gold/rte")
