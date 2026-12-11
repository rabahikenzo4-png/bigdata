"""Tableau de bord Streamlit.

Lancement :  streamlit run dashboard/app.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from etl_optimizer.config import load_settings  # noqa: E402

settings = load_settings()
P = settings["paths"]

st.set_page_config(page_title="ML-Guided Adaptive ETL Optimizer", layout="wide")
st.title("ML-Guided Adaptive ETL Optimizer")

runs_path = Path(P["telemetry"])
if not runs_path.exists():
    st.warning("Aucune execution enregistree. Lancez `python -m etl_optimizer all --profile quick`.")
    st.stop()

runs = pd.read_csv(runs_path)
ok = runs[runs["status"] == "OK"]

c1, c2, c3, c4 = st.columns(4)
c1.metric("Executions", len(runs))
c2.metric("Jeux de donnees", runs["dataset"].nunique())
c3.metric("Echecs", int((runs["status"] != "OK").sum()))
meta_file = Path(P["models"]) / "model_meta.json"
if meta_file.exists():
    meta = json.loads(meta_file.read_text())
    c4.metric("Modele", meta["model"], help=f"entraine le {meta['trained_at']} sur {meta['n_runs']} runs")

tab1, tab2, tab3, tab4 = st.tabs(["Evaluation", "Exploration", "Modele", "Historique brut"])

with tab1:
    ev = Path(P["reports"]) / "evaluation.csv"
    if ev.exists():
        res = pd.read_csv(ev)
        st.subheader("Spark par defaut vs configuration choisie par le ML (jeux jamais vus)")
        a, b = st.columns(2)
        a.metric("Speedup moyen", f"x{res['speedup'].mean():.2f}")
        b.metric("Regret moyen (1.0 = optimal)", f"{res['regret'].mean():.2f}")
        long = res.melt(id_vars="dataset", value_vars=["default_s", "ml_s", "best_s"],
                        var_name="strategie", value_name="duree_s")
        st.plotly_chart(px.bar(long, x="dataset", y="duree_s", color="strategie", barmode="group"),
                        use_container_width=True)
        st.dataframe(res, use_container_width=True)
    else:
        st.info("Lancez `python -m etl_optimizer evaluate` pour voir les resultats.")

with tab2:
    st.subheader("Effet de chaque parametre sur la duree")
    explore = ok[ok["mode"] == "explore"]
    knob = st.selectbox("Parametre", list(settings["knobs"].keys()))
    st.plotly_chart(px.box(explore, x=knob, y="duration_seconds", color="dataset", points="all"),
                    use_container_width=True)
    st.plotly_chart(px.scatter(explore, x="input_mb", y="duration_seconds", color=knob,
                               hover_data=["dataset", "config_key"], log_x=True),
                    use_container_width=True)

with tab3:
    fi = Path(P["reports"]) / "feature_importance.csv"
    cv = Path(P["reports"]) / "cv_scores.csv"
    pr = Path(P["reports"]) / "cv_predictions.csv"
    if cv.exists():
        st.subheader("Comparaison des modeles (validation croisee groupee par jeu)")
        st.dataframe(pd.read_csv(cv), use_container_width=True)
    col_a, col_b = st.columns(2)
    if pr.exists():
        d = pd.read_csv(pr)
        fig = px.scatter(d, x="actual", y="predicted", color="dataset", title="Predit vs reel")
        m = max(d["actual"].max(), d["predicted"].max())
        fig.add_shape(type="line", x0=0, y0=0, x1=m, y1=m, line=dict(dash="dash"))
        col_a.plotly_chart(fig, use_container_width=True)
    if fi.exists():
        d = pd.read_csv(fi).head(15)
        col_b.plotly_chart(px.bar(d, x="importance", y="feature", orientation="h",
                                  title="Importance des variables").update_yaxes(autorange="reversed"),
                           use_container_width=True)

with tab4:
    st.dataframe(runs.sort_values("timestamp", ascending=False), use_container_width=True)
