import io
import json
import os
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from hdfs import InsecureClient
from kafka import KafkaConsumer

KAFKA = os.getenv("KAFKA", "kafka:9092")
WEBHDFS = os.getenv("WEBHDFS", "http://namenode:9870")
GOLD = os.getenv("GOLD", "/gold/rte")

FILIERES = ["nucleaire", "hydraulique", "eolien", "solaire", "bioenergies", "thermique"]
COULEURS = {"nucleaire": "#f2c037", "hydraulique": "#2b7bba", "eolien": "#7fc8a9", "solaire": "#f28e2b",
            "bioenergies": "#59a14f", "thermique": "#8c8c8c"}

st.set_page_config(page_title="RTE éCO2mix - Big Data", layout="wide")
st.title("⚡ Réseau électrique français : RTE éCO2mix")


@st.cache_data(ttl=30)
def lire_alertes():
    consumer = KafkaConsumer("rte_alerts", bootstrap_servers=KAFKA, auto_offset_reset="earliest",
                             enable_auto_commit=False, consumer_timeout_ms=3000)
    lignes = [json.loads(m.value) for m in consumer]
    consumer.close()
    if not lignes:
        return pd.DataFrame()
    df = pd.DataFrame(lignes)
    df["date_heure"] = pd.to_datetime(df["date_heure"])
    return df.drop_duplicates(["niveau", "zone", "date_heure"]).sort_values("date_heure")


@st.cache_data(ttl=300)
def lister_gold():
    client = InsecureClient(WEBHDFS, user="root")
    if not client.status(GOLD, strict=False):
        return {}
    jeux = {}
    for dossier, _, fichiers in client.walk(GOLD):
        donnees = [f for f in fichiers if f.endswith((".json", ".csv", ".parquet")) and not f.startswith(("_", "."))]
        if donnees:
            jeux[dossier.replace(GOLD + "/", "")] = [f"{dossier}/{f}" for f in donnees]
    return jeux


@st.cache_data(ttl=300)
def lire_gold(fichiers):
    client = InsecureClient(WEBHDFS, user="root")
    morceaux = []
    for f in fichiers:
        with client.read(f) as r:
            contenu = r.read()
        if f.endswith(".parquet"):
            morceaux.append(pd.read_parquet(io.BytesIO(contenu)))
        elif f.endswith(".csv"):
            morceaux.append(pd.read_csv(io.BytesIO(contenu)))
        elif contenu.strip():
            morceaux.append(pd.read_json(io.BytesIO(contenu), lines=True))
    return pd.concat(morceaux, ignore_index=True) if morceaux else pd.DataFrame()


def jauge(titre, valeur, maxi, seuils, suffixe=""):
    fig = go.Figure(go.Indicator(
        mode="gauge+number", value=valeur, number={"suffix": suffixe},
        title={"text": titre},
        gauge={"axis": {"range": [0, maxi]},
               "bar": {"color": "#1f4e79"},
               "steps": [{"range": [a, b], "color": c} for a, b, c in seuils]}))
    fig.update_layout(height=250, margin=dict(t=60, b=10, l=30, r=30))
    return fig


onglet_tr, onglet_regions, onglet_histo = st.tabs(["Temps réel (Kafka)", "Régions", "Historique (Spark batch)"])


@st.fragment(run_every=60)
def temps_reel():
    df = lire_alertes()
    if df.empty:
        st.info("Pas encore de données dans le topic rte_alerts (producteur ou streaming pas lancé ?)")
        return
    nat = df[df["niveau"] == "national"]
    if nat.empty:
        st.info("Pas encore de mesure nationale.")
        return
    der = nat.iloc[-1]
    st.caption(f"Dernière mesure : {der['date_heure']:%d/%m/%Y %H:%M} UTC · {len(df)} messages lus dans rte_alerts")

    c1, c2, c3 = st.columns(3)
    c1.plotly_chart(jauge("Consommation (MW)", der["consommation"], 100000,
                          [(0, 70000, "#e8f5e9"), (70000, 80000, "#fff3cd"), (80000, 100000, "#f8d7da")]),
                    use_container_width=True)
    c2.plotly_chart(jauge("CO2 (g/kWh)", der.get("taux_co2") or 0, 150,
                          [(0, 50, "#e8f5e9"), (50, 150, "#f8d7da")]), use_container_width=True)
    c3.plotly_chart(jauge("Part renouvelable", der["part_renouvelable"], 100,
                          [(0, 15, "#f8d7da"), (15, 100, "#e8f5e9")], " %"), use_container_width=True)

    alertes = der.get("alertes") or []
    if alertes:
        st.error("Alertes en cours : " + ", ".join(alertes))
    else:
        st.success("Aucune alerte sur la dernière mesure")

    g1, g2 = st.columns(2)
    fig = px.line(nat, x="date_heure", y=["consommation", "prevision_j"],
                  labels={"value": "MW", "date_heure": "", "variable": ""},
                  title="Consommation réalisée vs prévision du jour")
    g1.plotly_chart(fig, use_container_width=True)

    mix = nat.melt(id_vars="date_heure", value_vars=FILIERES, var_name="filiere", value_name="MW")
    fig = px.area(mix, x="date_heure", y="MW", color="filiere", color_discrete_map=COULEURS,
                  title="Production par filière", labels={"date_heure": ""})
    g2.plotly_chart(fig, use_container_width=True)

    g3, g4 = st.columns(2)
    fig = px.line(nat, x="date_heure", y="taux_co2", title="Intensité carbone (g CO2/kWh)",
                  labels={"date_heure": "", "taux_co2": "g/kWh"})
    fig.add_hline(y=50, line_dash="dash", line_color="red")
    g3.plotly_chart(fig, use_container_width=True)

    fig = px.line(nat, x="date_heure", y=["part_renouvelable", "part_bas_carbone"],
                  title="Part renouvelable / bas carbone (%)", labels={"value": "%", "date_heure": "", "variable": ""})
    g4.plotly_chart(fig, use_container_width=True)

    st.subheader("Historique des alertes")
    avec = df[df["nb_alertes"] > 0].sort_values("date_heure", ascending=False)
    if avec.empty:
        st.write("Aucune alerte sur la période.")
    else:
        st.dataframe(avec[["date_heure", "zone", "consommation", "taux_co2", "part_renouvelable",
                           "ecart_prevision_pct", "alertes"]].head(100),
                     use_container_width=True, hide_index=True)


@st.fragment(run_every=60)
def regions():
    df = lire_alertes()
    reg = df[df["niveau"] == "regional"] if not df.empty else df
    if reg.empty:
        st.info("Pas encore de données régionales.")
        return
    der = reg.sort_values("date_heure").groupby("zone").tail(1).sort_values("consommation", ascending=False)
    st.caption(f"Dernière mesure régionale : {der['date_heure'].max():%d/%m/%Y %H:%M} UTC")

    r1, r2 = st.columns(2)
    fig = px.bar(der, x="zone", y=["consommation", "production"], barmode="group",
                 title="Consommation et production par région (MW)", labels={"value": "MW", "zone": "", "variable": ""})
    r1.plotly_chart(fig, use_container_width=True)

    fig = px.bar(der.sort_values("ech_physiques"), x="ech_physiques", y="zone", orientation="h",
                 color="statut_echanges", color_discrete_map={"importateur": "#d62728", "exportateur": "#2ca02c"},
                 title="Solde des échanges (MW, > 0 = la région importe)", labels={"ech_physiques": "MW", "zone": ""})
    r2.plotly_chart(fig, use_container_width=True)

    mix = der.melt(id_vars="zone", value_vars=FILIERES, var_name="filiere", value_name="MW")
    fig = px.bar(mix, x="zone", y="MW", color="filiere", color_discrete_map=COULEURS,
                 title="Mix de production par région", labels={"zone": ""})
    st.plotly_chart(fig, use_container_width=True)

    zone = st.selectbox("Évolution d'une région", sorted(reg["zone"].unique()))
    fig = px.line(reg[reg["zone"] == zone], x="date_heure", y=["consommation", "production"],
                  title=zone, labels={"value": "MW", "date_heure": "", "variable": ""})
    st.plotly_chart(fig, use_container_width=True)


def historique():
    try:
        jeux = lister_gold()
    except Exception as e:
        st.warning(f"HDFS inaccessible : {e}")
        return
    if not jeux:
        st.info(f"Aucun résultat dans {GOLD} : lancer les jobs Spark batch.")
        return
    nom = st.selectbox("Résultat Spark (couche gold)", sorted(jeux))
    df = lire_gold(tuple(jeux[nom]))
    st.caption(f"{len(df)} lignes · {len(jeux[nom])} fichier(s) dans {GOLD}/{nom}")
    st.dataframe(df.head(500), use_container_width=True, hide_index=True)

    if df.empty:
        return
    colonnes = list(df.columns)
    numeriques = list(df.select_dtypes("number").columns)
    if not numeriques:
        return
    c1, c2, c3, c4 = st.columns(4)
    x = c1.selectbox("Axe X", colonnes)
    y = c2.multiselect("Axe Y", numeriques, default=[c for c in numeriques if c != x][:1])
    couleur = c3.selectbox("Couleur", [None] + colonnes)
    type_ = c4.selectbox("Graphique", ["ligne", "barres", "aire", "nuage de points"])
    if not y:
        return
    trace = {"ligne": px.line, "barres": px.bar, "aire": px.area, "nuage de points": px.scatter}[type_]
    donnees = df.sort_values(x)
    if couleur:
        fig = trace(donnees, x=x, y=y[0], color=couleur)
    else:
        fig = trace(donnees, x=x, y=y)
    st.plotly_chart(fig, use_container_width=True)


with onglet_tr:
    temps_reel()
with onglet_regions:
    regions()
with onglet_histo:
    historique()
