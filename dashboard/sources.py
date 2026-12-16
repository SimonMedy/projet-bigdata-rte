"""Accès aux données du dashboard : topic Kafka (temps réel) et couche gold HDFS (batch)."""
import io
import json
import os

import pandas as pd
import streamlit as st
from hdfs import InsecureClient
from kafka import KafkaConsumer

KAFKA = os.getenv("KAFKA", "kafka:9092")
WEBHDFS = os.getenv("WEBHDFS", "http://namenode:9870")
GOLD = os.getenv("GOLD", "/gold/rte")


def _client_hdfs():
    return InsecureClient(WEBHDFS, user="root")


@st.cache_data(ttl=30)
def lire_topic(topic):
    """Relit tout le topic depuis le début (quelques milliers de messages au plus)."""
    consumer = KafkaConsumer(topic, bootstrap_servers=KAFKA, auto_offset_reset="earliest",
                             enable_auto_commit=False, consumer_timeout_ms=3000)
    messages = [json.loads(m.value) for m in consumer]
    consumer.close()
    return pd.DataFrame(messages)


def lire_alertes():
    df = lire_topic("rte_alerts")
    if df.empty:
        return df
    df["date_heure"] = pd.to_datetime(df["date_heure"], utc=True)
    return df.drop_duplicates(["niveau", "zone", "date_heure"]).sort_values("date_heure")


def lire_agregats():
    """Fenêtres glissantes d'1 h calculées par Spark Streaming (topic rte_agregats)."""
    df = lire_topic("rte_agregats")
    if df.empty:
        return df
    df["debut"] = pd.to_datetime(df["debut"], utc=True)
    df["fin"] = pd.to_datetime(df["fin"], utc=True)
    return df.drop_duplicates("debut").sort_values("debut")


@st.cache_data(ttl=300)
def lister_gold():
    """Tables gold disponibles : {nom: [fichiers]}. Une table = un dossier écrit par Spark."""
    client = _client_hdfs()
    if not client.status(GOLD, strict=False):
        return {}
    tables = {}
    for dossier, _, fichiers in client.walk(GOLD):
        donnees = [f for f in fichiers
                   if f.endswith((".json", ".csv", ".parquet")) and not f.startswith(("_", "."))]
        if donnees:
            tables[dossier.replace(GOLD + "/", "")] = tuple(f"{dossier}/{f}" for f in donnees)
    return tables


@st.cache_data(ttl=300)
def lire_gold(fichiers):
    client = _client_hdfs()
    morceaux = []
    for chemin in fichiers:
        with client.read(chemin) as r:
            contenu = io.BytesIO(r.read())
        if chemin.endswith(".parquet"):
            morceaux.append(pd.read_parquet(contenu))
        elif chemin.endswith(".csv"):
            morceaux.append(pd.read_csv(contenu))
        elif contenu.getbuffer().nbytes:
            morceaux.append(pd.read_json(contenu, lines=True))
    return pd.concat(morceaux, ignore_index=True) if morceaux else pd.DataFrame()


def table_gold(nom):
    """Charge une table gold par son nom, ou un DataFrame vide si elle n'existe pas encore."""
    tables = lister_gold()
    return lire_gold(tables[nom]) if nom in tables else pd.DataFrame()
