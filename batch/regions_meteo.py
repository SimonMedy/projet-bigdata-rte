import os
from pyspark.sql import SparkSession, functions as F

MASTER = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
HDFS = os.getenv("HDFS", "hdfs://namenode:9000")
BRONZE = f"{HDFS}/bronze/rte"
GOLD = f"{HDFS}/gold/rte"

spark = (
    SparkSession.builder
    .appName("batch_regions_meteo")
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


# 1) Synthese par region (eco2mix-regional-cons-def.csv, 2,87 M lignes)
reg_raw = clean_columns(
    spark.read.csv(f"{BRONZE}/eco2mix-regional-cons-def.csv", header=True, sep=";")
)
reg_nums = ["consommation", "thermique", "nucleaire", "eolien", "solaire", "hydraulique", "bioenergies", "ech_physiques"]
reg = reg_raw
for c in reg_nums:
    reg = reg.withColumn(c, F.col(c).cast("double"))

reg = (
    reg.filter(F.col("consommation").isNotNull() & F.col("libelle_region").isNotNull())
       .withColumn("renouvelable", F.coalesce("eolien", F.lit(0.0)) + F.coalesce("solaire", F.lit(0.0))
                   + F.coalesce("hydraulique", F.lit(0.0)) + F.coalesce("bioenergies", F.lit(0.0)))
       .withColumn("production", F.coalesce("nucleaire", F.lit(0.0)) + F.coalesce("thermique", F.lit(0.0)) + F.col("renouvelable"))
       .withColumn("heure_h", F.substring("heure", 1, 2).cast("int"))
       .withColumn("mois", F.substring("date", 6, 2).cast("int"))
       .withColumn(
           "saison",
           F.when(F.col("mois").isin(12, 1, 2), "Hiver")
            .when(F.col("mois").isin(3, 4, 5), "Printemps")
            .when(F.col("mois").isin(6, 7, 8), "Ete")
            .otherwise("Automne")
       )
       .cache()
)
print(f"Lignes regionales valides : {reg.count()}")

regions_synthese = (
    reg.groupBy("code_insee_region", "libelle_region")
       .agg(
           F.round(F.avg("consommation"), 1).alias("conso_moy_mw"),
           F.round(F.max("consommation"), 1).alias("conso_max_mw"),
           F.round(F.avg("production"), 1).alias("prod_moy_mw"),
           F.round(F.avg("nucleaire"), 1).alias("nucleaire_mw"),
           F.round(F.avg("hydraulique"), 1).alias("hydraulique_mw"),
           F.round(F.avg("eolien"), 1).alias("eolien_mw"),
           F.round(F.avg("solaire"), 1).alias("solaire_mw"),
           F.round(F.avg("ech_physiques"), 1).alias("solde_echanges_mw"),
       )
       .withColumn(
           "part_renouvelable_pct",
           F.when(F.col("prod_moy_mw") > 0, F.round((F.col("hydraulique_mw") + F.col("eolien_mw") + F.col("solaire_mw")) / F.col("prod_moy_mw") * 100.0, 1)).otherwise(0.0)
       )
       .orderBy(F.desc("conso_moy_mw"))
)
regions_synthese.show(20, truncate=False)
regions_synthese.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/regions_synthese")

# 2) Profil horaire par saison (pics de consommation)
profil_horaire = (
    reg.groupBy("saison", "heure_h")
       .agg(F.round(F.avg("consommation"), 1).alias("conso_moy_region_mw"))
       .orderBy("saison", "heure_h")
)
profil_horaire.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/profil_horaire_saison")

# 3) Top metropoles (eco2mix-metropoles-tr.csv, 5 M lignes)
metro = clean_columns(
    spark.read.csv(f"{BRONZE}/eco2mix-metropoles-tr.csv", header=True, sep=";")
)
metro = (
    metro.withColumn("consommation", F.col("consommation").cast("double"))
         .filter(F.col("consommation").isNotNull() & F.col("libelle_metropole").isNotNull())
)
print(f"Lignes metropoles valides : {metro.count()}")

metropoles_top = (
    metro.groupBy("libelle_metropole")
         .agg(
             F.round(F.avg("consommation"), 1).alias("conso_moy_mw"),
             F.round(F.max("consommation"), 1).alias("conso_max_mw"),
             F.count("*").alias("nb_mesures"),
         )
         .orderBy(F.desc("conso_moy_mw"))
)
metropoles_top.show(15, truncate=False)
metropoles_top.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/metropoles_top")

# 4) Correlation temperature <-> consommation nationale quotidienne
temp = clean_columns(
    spark.read.csv(f"{BRONZE}/temperature-quotidienne-departementale.csv", header=True, sep=";")
)
temp_jour = (
    temp.withColumn("tmoy", F.col("tmoy").cast("double"))
        .filter(F.col("tmoy").isNotNull())
        .groupBy(F.col("date_obs").alias("date"))
        .agg(F.round(F.avg("tmoy"), 2).alias("tmoy_france"))
)

nat = clean_columns(
    spark.read.csv(f"{BRONZE}/eco2mix-national-cons-def.csv", header=True, sep=";")
)
nat_jour = (
    nat.withColumn("consommation", F.col("consommation").cast("double"))
       .withColumn("taux_co2", F.col("taux_co2").cast("double"))
       .filter(F.col("consommation").isNotNull())
       .groupBy("date")
       .agg(
           F.round(F.avg("consommation"), 1).alias("conso_moy_mw"),
           F.round(F.max("consommation"), 1).alias("conso_max_mw"),
           F.round(F.avg("taux_co2"), 2).alias("taux_co2_moy"),
       )
)

corr_temp = nat_jour.join(temp_jour, on="date", how="inner").orderBy("date").cache()
r_temp = corr_temp.stat.corr("tmoy_france", "conso_moy_mw")
print(f"Correlation temperature <-> consommation nationale : r = {r_temp:.3f} (sur {corr_temp.count()} jours)")

(
    corr_temp.withColumn(
        "tranche_temp",
        F.when(F.col("tmoy_france") < 5, "< 5 C")
         .when(F.col("tmoy_france") < 15, "5 - 15 C")
         .when(F.col("tmoy_france") < 25, "15 - 25 C")
         .otherwise("> 25 C")
    )
    .groupBy("tranche_temp")
    .agg(
        F.count("*").alias("nb_jours"),
        F.round(F.avg("conso_moy_mw"), 1).alias("conso_moy_mw"),
        F.round(F.avg("taux_co2_moy"), 1).alias("co2_moy"),
    )
    .show()
)
corr_temp.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/correlation_temperature_conso")

# 5) Correlation vent/soleil <-> production eolienne et solaire par region
meteo_reg = clean_columns(
    spark.read.csv(f"{BRONZE}/rayonnement-solaire-vitesse-vent-tri-horaires-regionaux.csv", header=True, sep=";")
)
meteo_jour = (
    meteo_reg.withColumn("date_jour", F.substring("date", 1, 10))
             .withColumn("uv100", F.col("uv100").cast("double"))
             .withColumn("ssrd03h", F.col("ssrd03h").cast("double"))
             .filter(F.col("uv100").isNotNull() & F.col("ssrd03h").isNotNull())
             .groupBy("code_insee_region", "region", "date_jour")
             .agg(
                 F.avg("uv100").alias("vent_ms"),
                 F.avg("ssrd03h").alias("soleil_wm2"),
             )
)

enr_jour = (
    reg.groupBy("code_insee_region", F.col("date").alias("date_jour"))
       .agg(
           F.avg("eolien").alias("eolien_mw"),
           F.avg("solaire").alias("solaire_mw"),
       )
)

meteo_enr = meteo_jour.join(enr_jour, on=["code_insee_region", "date_jour"], how="inner").cache()
r_vent = meteo_enr.stat.corr("vent_ms", "eolien_mw")
r_sol = meteo_enr.stat.corr("soleil_wm2", "solaire_mw")
print(f"Correlation vent <-> eolien : r = {r_vent:.3f} | soleil <-> solaire : r = {r_sol:.3f}")

meteo_enr_mensuel = (
    meteo_enr.withColumn("mois", F.substring("date_jour", 6, 2).cast("int"))
             .groupBy("region", "mois")
             .agg(
                 F.round(F.avg("vent_ms"), 2).alias("vent_moy_ms"),
                 F.round(F.avg("eolien_mw"), 1).alias("eolien_moy_mw"),
                 F.round(F.avg("soleil_wm2"), 1).alias("soleil_moy_wm2"),
                 F.round(F.avg("solaire_mw"), 1).alias("solaire_moy_mw"),
             )
             .orderBy("region", "mois")
)
meteo_enr_mensuel.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/correlation_meteo_renouvelables")

spark.stop()
print("Termine : tables Gold regions/metropoles/meteo ecrites dans /gold/rte")
