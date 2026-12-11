"""Modele ML : predire la duree d'un run ETL a partir du profil + configuration."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
from sklearn.inspection import permutation_importance
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, r2_score
from sklearn.model_selection import GroupKFold
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from .knobs import KNOB_NAMES
from .profiler import FEATURE_NAMES

ENGINEERED = ["log_input_mb", "rows_per_partition", "dim_fits_broadcast", "log_rows"]
MODEL_FEATURES = FEATURE_NAMES + KNOB_NAMES + ENGINEERED
TARGET = "duration_seconds"


def build_features(df: pd.DataFrame) -> pd.DataFrame:
    X = df.copy()
    for k in ("aqe_enabled", "cache_intermediate", "repartition_before_join"):
        X[k] = X[k].astype(int)
    X["log_input_mb"] = np.log1p(X["input_mb"])
    X["log_rows"] = np.log1p(X["est_rows"])
    X["rows_per_partition"] = X["est_rows"] / X["shuffle_partitions"]
    # la dimension (customers + products) tient-elle sous le seuil de broadcast ?
    X["dim_fits_broadcast"] = ((X["broadcast_threshold_mb"] > 0) &
                               (X["dim_mb"] * 3 < X["broadcast_threshold_mb"])).astype(int)
    return X[MODEL_FEATURES].astype(float)


def training_frame(runs: pd.DataFrame) -> pd.DataFrame:
    ok = runs[(runs["status"] == "OK") & (runs["mode"] != "warmup") & (runs["is_test"] == 0)]
    return ok.dropna(subset=[TARGET])


def candidate_models() -> dict:
    return {
        "ridge": make_pipeline(StandardScaler(), Ridge(alpha=1.0)),
        "random_forest": RandomForestRegressor(n_estimators=300, min_samples_leaf=2,
                                               random_state=0, n_jobs=-1),
        "gradient_boosting": HistGradientBoostingRegressor(max_iter=300, learning_rate=0.05,
                                                           min_samples_leaf=5, random_state=0),
    }


def cross_validate(df: pd.DataFrame, log=print) -> tuple[str, pd.DataFrame, pd.DataFrame]:
    """Validation croisee groupee par jeu de donnees (le modele est evalue sur des
    jeux qu'il n'a jamais vus). Retourne le meilleur modele, les scores et les
    predictions hors-echantillon."""
    X, y = build_features(df), np.log1p(df[TARGET].values)
    groups = df["dataset"].values
    n_splits = min(5, len(np.unique(groups)))
    if n_splits < 2:
        raise ValueError("il faut au moins 2 jeux de donnees d'entrainement")
    scores, preds = [], {}
    for name, model in candidate_models().items():
        oof = np.zeros(len(y))
        for tr, te in GroupKFold(n_splits=n_splits).split(X, y, groups):
            model.fit(X.iloc[tr], y[tr])
            oof[te] = model.predict(X.iloc[te])
        y_true, y_pred = np.expm1(y), np.expm1(oof)
        scores.append({"model": name,
                       "MAE_seconds": mean_absolute_error(y_true, y_pred),
                       "MAPE_%": float(np.mean(np.abs(y_pred - y_true) / y_true) * 100),
                       "R2_log": r2_score(y, oof)})
        preds[name] = y_pred
        log(f"  {name:<18} MAE={scores[-1]['MAE_seconds']:.3f}s  "
            f"MAPE={scores[-1]['MAPE_%']:.1f}%  R2(log)={scores[-1]['R2_log']:.3f}")
    scores_df = pd.DataFrame(scores).sort_values("MAE_seconds")
    best = scores_df.iloc[0]["model"]
    oof_df = pd.DataFrame({"dataset": groups, "actual": np.expm1(y), "predicted": preds[best]})
    return best, scores_df, oof_df


def train(runs: pd.DataFrame, models_dir: Path, reports_dir: Path | None = None,
          log=print) -> dict:
    df = training_frame(runs)
    log(f"Entrainement sur {len(df)} runs, {df['dataset'].nunique()} jeux de donnees")
    best, scores, oof = cross_validate(df, log=log)
    model = candidate_models()[best]
    X, y = build_features(df), np.log1p(df[TARGET].values)
    model.fit(X, y)

    imp = permutation_importance(model, X, y, n_repeats=5, random_state=0)
    importance = (pd.DataFrame({"feature": MODEL_FEATURES, "importance": imp.importances_mean})
                  .sort_values("importance", ascending=False))

    models_dir = Path(models_dir)
    models_dir.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, models_dir / "duration_model.joblib")
    meta = {"model": best, "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "n_runs": int(len(df)), "n_datasets": int(df["dataset"].nunique()),
            "features": MODEL_FEATURES, "cv_scores": scores.to_dict(orient="records")}
    with open(models_dir / "model_meta.json", "w", encoding="utf-8") as fh:
        json.dump(meta, fh, indent=2)

    if reports_dir:
        reports_dir = Path(reports_dir)
        reports_dir.mkdir(parents=True, exist_ok=True)
        scores.to_csv(reports_dir / "cv_scores.csv", index=False)
        oof.to_csv(reports_dir / "cv_predictions.csv", index=False)
        importance.to_csv(reports_dir / "feature_importance.csv", index=False)
    log(f"Meilleur modele : {best} -> {models_dir / 'duration_model.joblib'}")
    return meta


def load_model(models_dir: Path):
    path = Path(models_dir) / "duration_model.joblib"
    if not path.exists():
        raise FileNotFoundError("Aucun modele entraine. Lancez d'abord : python -m etl_optimizer train")
    return joblib.load(path)
