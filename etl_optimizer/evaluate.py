"""Evaluation : ML vs configuration par defaut de Spark, sur des jeux jamais vus.

Pour chaque jeu de test :
  - default  : duree avec la config par defaut de Spark (baseline)
  - ml       : duree avec la config recommandee par le modele
  - best     : meilleure duree observee pendant l'exploration ("oracle" approche)
Indicateurs : speedup = default / ml   ;   regret = ml / best  (1.0 = parfait)
"""
from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from .config import is_test_dataset  # noqa: E402
from .knobs import default_config  # noqa: E402
from .model import load_model  # noqa: E402
from .optimizer import recommend  # noqa: E402
from .runner import execute_run, get_profile  # noqa: E402
from .telemetry import load_runs  # noqa: E402


def evaluate(spark, settings: dict, datasets: list[dict], repeats: int = 2, log=print) -> pd.DataFrame:
    model = load_model(settings["paths"]["models"])
    test_sets = [d["name"] for d in datasets if is_test_dataset(d["name"], settings)]
    if not test_sets:
        raise ValueError("aucun jeu de test (prefixes test_prefixes dans settings.yaml)")
    results = []
    for name in test_sets:
        profile = get_profile(spark, settings, name)
        cfg_ml, pred, _, _ = recommend(model, profile, settings, epsilon=0.0)
        durations = {"default": [], "ml": []}
        for _ in range(repeats):  # alternance pour limiter le biais de cache OS
            for label, cfg in (("default", default_config(settings)), ("ml", cfg_ml)):
                rec = execute_run(spark, settings, name, cfg, mode=f"eval_{label}",
                                  extra={"predicted_seconds": round(pred, 3) if label == "ml" else None})
                if rec["status"] == "OK":
                    durations[label].append(rec["duration_seconds"])
        d_def = min(durations["default"]) if durations["default"] else float("nan")
        d_ml = min(durations["ml"]) if durations["ml"] else float("nan")
        results.append({"dataset": name, "default_s": d_def, "ml_s": d_ml,
                        "predicted_ml_s": round(pred, 3), "speedup": d_def / d_ml})
        log(f"{name:<6} default={d_def:.2f}s  ml={d_ml:.2f}s  speedup=x{d_def / d_ml:.2f}")

    res = pd.DataFrame(results)
    runs = load_runs(settings["paths"]["telemetry"])
    explore = runs[(runs["mode"] == "explore") & (runs["status"] == "OK")]
    best = explore.groupby("dataset")["duration_seconds"].min().rename("best_explored_s")
    res = res.merge(best, left_on="dataset", right_index=True, how="left")
    res["best_s"] = res[["best_explored_s", "ml_s", "default_s"]].min(axis=1)
    res["regret"] = res["ml_s"] / res["best_s"]

    out = Path(settings["paths"]["reports"])
    out.mkdir(parents=True, exist_ok=True)
    res.to_csv(out / "evaluation.csv", index=False)
    make_charts(settings)
    log(f"\nSpeedup moyen : x{res['speedup'].mean():.2f} | regret moyen : {res['regret'].mean():.2f}")
    log(f"Resultats et graphiques dans {out}")
    return res


def make_charts(settings: dict) -> None:
    out = Path(settings["paths"]["reports"])
    ev = out / "evaluation.csv"
    if ev.exists():
        res = pd.read_csv(ev)
        ax = res.set_index("dataset")[["default_s", "ml_s", "best_s"]].plot.bar(
            figsize=(8, 4.5), color=["#9aa0a6", "#1a73e8", "#34a853"])
        ax.set_ylabel("duree (s)")
        ax.set_title("Duree de l'ETL : config Spark par defaut vs config choisie par le ML")
        ax.legend(["Spark par defaut", "ML-guided", "meilleure observee"])
        plt.tight_layout()
        plt.savefig(out / "evaluation_durations.png", dpi=120)
        plt.close()
    cv = out / "cv_predictions.csv"
    if cv.exists():
        df = pd.read_csv(cv)
        fig, ax = plt.subplots(figsize=(5, 5))
        ax.scatter(df["actual"], df["predicted"], s=14, alpha=0.7)
        lim = [0, max(df["actual"].max(), df["predicted"].max()) * 1.05]
        ax.plot(lim, lim, "k--", lw=1)
        ax.set_xlabel("duree reelle (s)")
        ax.set_ylabel("duree predite (s)")
        ax.set_title("Predictions hors-echantillon (GroupKFold)")
        plt.tight_layout()
        plt.savefig(out / "cv_predicted_vs_actual.png", dpi=120)
        plt.close()
    fi = out / "feature_importance.csv"
    if fi.exists():
        df = pd.read_csv(fi).head(12).iloc[::-1]
        fig, ax = plt.subplots(figsize=(6, 4.5))
        ax.barh(df["feature"], df["importance"], color="#1a73e8")
        ax.set_title("Importance des variables (permutation)")
        plt.tight_layout()
        plt.savefig(out / "feature_importance.png", dpi=120)
        plt.close()
