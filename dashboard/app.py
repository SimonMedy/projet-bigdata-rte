"""Dashboard RTE éCO2mix : temps réel (Kafka) et historique (tables gold produites par Spark)."""
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from sources import GOLD, lire_agregats, lire_alertes, lire_gold, lister_gold, table_gold

FILIERES = ["nucleaire", "hydraulique", "eolien", "solaire", "bioenergies", "thermique"]
COULEURS = {"nucleaire": "#f2c037", "hydraulique": "#2b7bba", "eolien": "#7fc8a9", "solaire": "#f28e2b",
            "bioenergies": "#59a14f", "thermique": "#8c8c8c"}
PAYS = {"angleterre_mw": "Angleterre", "espagne_mw": "Espagne", "italie_mw": "Italie",
        "suisse_mw": "Suisse", "allemagne_belgique_mw": "Allemagne-Belgique"}

st.set_page_config(page_title="RTE éCO2mix - Big Data", layout="wide")
st.title("⚡ Réseau électrique français : RTE éCO2mix")


def jauge(titre, valeur, maxi, seuils, suffixe=""):
    fig = go.Figure(go.Indicator(
        mode="gauge+number", value=valeur, number={"suffix": suffixe},
        title={"text": titre},
        gauge={"axis": {"range": [0, maxi]},
               "bar": {"color": "#1f4e79"},
               "steps": [{"range": [a, b], "color": c} for a, b, c in seuils]}))
    fig.update_layout(height=250, margin=dict(t=60, b=10, l=30, r=30))
    return fig


# ---------------------------------------------------------------- temps réel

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

    if pd.notna(der.get("conso_reference")):
        m1, m2, m3 = st.columns(3)
        m1.metric("Consommation actuelle", f"{der['consommation']:,.0f} MW".replace(",", " "))
        m2.metric(f"Normale ({der['type_jour']}, {int(der['heure'])}h, mois {int(der['mois'])})",
                  f"{der['conso_reference']:,.0f} MW".replace(",", " "))
        m3.metric("Écart à la normale", f"{der['ecart_reference_pct']:+.1f} %",
                  f"{der['score_z']:+.2f} écart-type", delta_color="off")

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

    ref = nat.dropna(subset=["conso_reference"]) if "conso_reference" in nat else nat.iloc[0:0]
    if not ref.empty:
        st.subheader("Temps réel vs historique (profil 2021-2025)")
        haut = ref["conso_reference"] + 2 * ref["conso_reference_std"]
        bas = ref["conso_reference"] - 2 * ref["conso_reference_std"]
        fig = go.Figure([
            go.Scatter(x=ref["date_heure"], y=haut, line=dict(width=0), showlegend=False, hoverinfo="skip"),
            go.Scatter(x=ref["date_heure"], y=bas, fill="tonexty", fillcolor="rgba(31,78,121,0.15)",
                       line=dict(width=0), name="normale ± 2 écarts-types"),
            go.Scatter(x=ref["date_heure"], y=ref["conso_reference"], name="normale",
                       line=dict(color="#1f4e79", dash="dash")),
            go.Scatter(x=ref["date_heure"], y=ref["consommation"], name="consommation réelle",
                       line=dict(color="#d62728")),
        ])
        fig.update_layout(yaxis_title="MW", height=400)
        st.plotly_chart(fig, use_container_width=True)

    fenetres = lire_agregats()
    if not fenetres.empty:
        st.subheader("Moyennes glissantes sur 1 h (Spark Structured Streaming)")
        f1, f2 = st.columns(2)
        fig = go.Figure([
            go.Scatter(x=fenetres["fin"], y=fenetres["conso_max"], name="max sur 1 h", line=dict(dash="dot")),
            go.Scatter(x=fenetres["fin"], y=fenetres["conso_moy"], name="moyenne sur 1 h"),
        ])
        fig.update_layout(title="Consommation (MW)", xaxis_title="fin de fenêtre")
        f1.plotly_chart(fig, use_container_width=True)
        fig = px.bar(fenetres, x="fin", y="nb_alertes", title="Alertes par fenêtre d'1 h",
                     labels={"fin": "fin de fenêtre", "nb_alertes": "alertes"})
        f2.plotly_chart(fig, use_container_width=True)

    st.subheader("Historique des alertes")
    avec = df[df["nb_alertes"] > 0].sort_values("date_heure", ascending=False)
    if avec.empty:
        st.write("Aucune alerte sur la période.")
    else:
        colonnes = ["date_heure", "zone", "consommation", "taux_co2", "part_renouvelable",
                    "ecart_prevision_pct", "ecart_reference_pct", "alertes"]
        st.dataframe(avec[[c for c in colonnes if c in avec]].head(100),
                     use_container_width=True, hide_index=True)


# ---------------------------------------------------------------- régions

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


# ---------------------------------------------------------------- historique (gold)

def mix_annuel():
    df = table_gold("mix_national_annuel")
    if df.empty:
        return
    df = df.sort_values("annee")
    st.subheader("Mix de production national par année")
    mix = df.melt(id_vars="annee", value_vars=[f"{f}_mw" for f in FILIERES], var_name="filiere", value_name="MW")
    mix["filiere"] = mix["filiere"].str.replace("_mw", "")
    fig = px.bar(mix, x="annee", y="MW", color="filiere", color_discrete_map=COULEURS,
                 labels={"annee": "", "MW": "puissance moyenne (MW)"})
    st.plotly_chart(fig, use_container_width=True)

    c1, c2 = st.columns(2)
    fig = px.line(df, x="annee", y=["part_renouvelable_pct", "part_bas_carbone_pct"], markers=True,
                  title="Part renouvelable / bas carbone (%)", labels={"value": "%", "annee": "", "variable": ""})
    c1.plotly_chart(fig, use_container_width=True)
    fig = px.bar(df, x="annee", y="taux_co2_moy", title="Intensité carbone moyenne (g CO2/kWh)",
                 labels={"annee": "", "taux_co2_moy": "g/kWh"})
    c2.plotly_chart(fig, use_container_width=True)


def mix_mensuel():
    df = table_gold("mix_national_mensuel")
    if df.empty:
        return
    df = df.sort_values("annee_mois")
    st.subheader("Évolution mensuelle")
    c1, c2 = st.columns(2)
    fig = px.line(df, x="annee_mois", y="consommation_moy_mw", title="Consommation moyenne (MW)",
                  labels={"annee_mois": "", "consommation_moy_mw": "MW"})
    c1.plotly_chart(fig, use_container_width=True)
    fig = px.line(df, x="annee_mois", y=["eolien_mw", "solaire_mw"], title="Éolien et solaire (MW moyens)",
                  labels={"annee_mois": "", "value": "MW", "variable": ""})
    c2.plotly_chart(fig, use_container_width=True)


def echanges():
    df = table_gold("echanges_frontaliers_annuel")
    if df.empty:
        return
    st.subheader("Échanges commerciaux aux frontières (MW moyens, < 0 = la France exporte)")
    ech = df.melt(id_vars="annee", value_vars=list(PAYS), var_name="pays", value_name="MW")
    ech["pays"] = ech["pays"].map(PAYS)
    fig = px.bar(ech.sort_values("annee"), x="annee", y="MW", color="pays", barmode="group",
                 labels={"annee": ""})
    st.plotly_chart(fig, use_container_width=True)


def interconnexions():
    df = table_gold("interconnexions_limitantes")
    if df.empty:
        return
    st.subheader("Interconnexions les plus souvent limitantes (zone CWE)")
    top = df.sort_values("nb_limitante", ascending=False).head(15).sort_values("nb_limitante")
    fig = px.bar(top, x="nb_limitante", y="nom_de_la_cnec", orientation="h", color="taux_congestion_pct",
                 color_continuous_scale="Reds",
                 labels={"nb_limitante": "nombre d'heures limitantes", "nom_de_la_cnec": "",
                         "taux_congestion_pct": "% du temps"})
    fig.update_layout(height=550)
    st.plotly_chart(fig, use_container_width=True)


def explorateur(tables):
    with st.expander("Explorer une table gold"):
        nom = st.selectbox("Table", sorted(tables))
        df = lire_gold(tables[nom])
        st.caption(f"{len(df)} lignes · {GOLD}/{nom}")
        st.dataframe(df.head(500), use_container_width=True, hide_index=True)


def historique():
    try:
        tables = lister_gold()
    except Exception as e:
        st.warning(f"HDFS inaccessible : {e}")
        return
    if not tables:
        st.info(f"Aucune table dans {GOLD} : lancer les jobs Spark batch.")
        return
    mix_annuel()
    mix_mensuel()
    echanges()
    interconnexions()
    explorateur(tables)


onglet_tr, onglet_regions, onglet_histo = st.tabs(["Temps réel (Kafka)", "Régions", "Historique (Spark batch)"])
with onglet_tr:
    temps_reel()
with onglet_regions:
    regions()
with onglet_histo:
    historique()
