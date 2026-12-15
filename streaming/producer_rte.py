import json
import os
import time
import requests
from kafka import KafkaProducer

KAFKA = os.getenv("KAFKA", "kafka:9092")
TOPIC = os.getenv("TOPIC", "rte_realtime")
ATTENTE = int(os.getenv("ATTENTE", "300"))        # l'API est mise à jour toutes les 15 min
API = "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/{}/records"

CHAMPS = ["consommation", "prevision_j", "prevision_j1", "nucleaire", "eolien", "solaire", "hydraulique",
          "bioenergies", "thermique", "gaz", "fioul", "charbon", "pompage", "ech_physiques", "taux_co2",
          "stockage_batterie", "destockage_batterie"]


def nombre(v):
    # l'API renvoie parfois les nombres en texte ("4541")
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def lire(dataset, depuis, limite=100):
    params = {"where": f"consommation is not null and date_heure > '{depuis}'",
              "order_by": "date_heure", "limit": limite}
    r = requests.get(API.format(dataset), params=params, timeout=60)
    r.raise_for_status()
    return r.json()["results"]


def normaliser(rec, niveau):
    msg = {"niveau": niveau, "date_heure": rec["date_heure"]}
    if niveau == "national":
        msg["zone"] = "France"
        msg["code_region"] = None
    else:
        msg["zone"] = rec["libelle_region"]
        msg["code_region"] = rec["code_insee_region"]
    for c in CHAMPS:
        msg[c] = nombre(rec.get(c))
    if niveau == "national":
        # au national il n'y a pas de colonne thermique : gaz + fioul + charbon
        msg["thermique"] = sum(msg[c] or 0 for c in ["gaz", "fioul", "charbon"])
    return msg


producer = KafkaProducer(bootstrap_servers=KAFKA,
                         key_serializer=lambda k: k.encode("utf-8"),
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"))

# au démarrage on renvoie les dernières 24 h pour avoir de l'historique dans le dashboard
depuis = {"national": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 24 * 3600)),
          "regional": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 24 * 3600))}
datasets = {"national": "eco2mix-national-tr", "regional": "eco2mix-regional-tr"}

while True:
    for niveau, dataset in datasets.items():
        try:
            envoyes = 0
            while True:
                recs = lire(dataset, depuis[niveau])
                for rec in recs:
                    msg = normaliser(rec, niveau)
                    producer.send(TOPIC, key=msg["zone"], value=msg)
                    depuis[niveau] = rec["date_heure"]
                envoyes += len(recs)
                if len(recs) < 100:
                    break
            producer.flush()
            print(f"{niveau} : {envoyes} mesure(s) envoyée(s), dernière = {depuis[niveau]}", flush=True)
        except Exception as e:
            print(f"{niveau} : erreur {e}", flush=True)
    time.sleep(ATTENTE)
