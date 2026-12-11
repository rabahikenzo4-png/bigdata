"""Optimiseur adaptatif : choisit la configuration, l'execute, apprend du resultat.

Boucle adaptative (feedback loop) :
    1. profiler les nouvelles donnees           (profiler.py)
    2. predire la duree de CHAQUE configuration (model.py)
    3. choisir la meilleure (ou explorer avec une probabilite epsilon)
    4. executer l'ETL et mesurer                (runner.py)
    5. ajouter le resultat a l'historique, re-entrainer periodiquement
"""
from __future__ import annotations

import json
import random
from pathlib import Path

import numpy as np
import pandas as pd

from .knobs import all_configs, config_key
from .model import build_features, load_model, train
from .runner import execute_run, get_profile
from .telemetry import load_runs


def rank_configs(model, profile: dict, settings: dict) -> pd.DataFrame:
    configs = all_configs(settings)
    rows = pd.DataFrame([{**profile, **c} for c in configs])
    rows["predicted_seconds"] = np.expm1(model.predict(build_features(rows)))
    rows["config_key"] = [config_key(c) for c in configs]
    return rows.sort_values("predicted_seconds").reset_index(drop=True)


def recommend(model, profile: dict, settings: dict, epsilon: float = 0.0,
              rng: random.Random | None = None) -> tuple[dict, float, bool, pd.DataFrame]:
    """Retourne (config, duree predite, exploration?, classement complet)."""
    rng = rng or random.Random()
    ranking = rank_configs(model, profile, settings)
    explored = rng.random() < epsilon
    row = ranking.iloc[rng.randrange(len(ranking))] if explored else ranking.iloc[0]
    knobs = list(settings["knobs"].keys())
    cfg = {k: (bool(row[k]) if isinstance(settings["knobs"][k][0], bool) else int(row[k])) for k in knobs}
    return cfg, float(row["predicted_seconds"]), explored, ranking


def _state_path(settings: dict) -> Path:
    return Path(settings["paths"]["models"]) / "optimizer_state.json"


def adaptive_run(spark, settings: dict, dataset: str, log=print) -> dict:
    model = load_model(settings["paths"]["models"])
    profile = get_profile(spark, settings, dataset)
    opt = settings["optimizer"]
    cfg, pred, explored, ranking = recommend(model, profile, settings, epsilon=opt["epsilon"])
    log(f"Profil de '{dataset}': {profile['est_rows']:,} lignes, {profile['input_mb']} Mo, "
        f"skew={profile['key_skew_ratio']}")
    log(f"Config choisie ({'EXPLORATION' if explored else 'meilleure predite'}): {config_key(cfg)}")
    log(f"Duree predite : {pred:.2f}s")
    rec = execute_run(spark, settings, dataset, cfg, mode="adaptive",
                      extra={"predicted_seconds": round(pred, 3), "explored": int(explored)})
    log(f"Duree reelle  : {rec.get('duration_seconds')}s ({rec['status']})")

    # compteur de runs depuis le dernier entrainement -> re-entrainement
    state_file = _state_path(settings)
    state = json.loads(state_file.read_text()) if state_file.exists() else {"since_train": 0}
    state["since_train"] += 1
    if state["since_train"] >= opt["retrain_every"]:
        log("Re-entrainement du modele avec les nouvelles executions...")
        train(load_runs(settings["paths"]["telemetry"]), settings["paths"]["models"],
              settings["paths"]["reports"], log=log)
        state["since_train"] = 0
    state_file.write_text(json.dumps(state))
    return rec
