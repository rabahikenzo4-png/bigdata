"""Interface en ligne de commande.

    python -m etl_optimizer check                  # verifie l'environnement
    python -m etl_optimizer generate  --profile quick
    python -m etl_optimizer experiment --profile quick
    python -m etl_optimizer train
    python -m etl_optimizer evaluate  --profile quick
    python -m etl_optimizer optimize  --dataset q_s2
    python -m etl_optimizer all       --profile quick   # tout enchaine
"""
from __future__ import annotations

import argparse
import shutil
import sys
import time

from .config import load_settings


def _datasets(settings, profile):
    if profile not in settings["datasets"]:
        sys.exit(f"profil inconnu '{profile}'. Choix : {list(settings['datasets'])}")
    return settings["datasets"][profile]


def cmd_check(settings, args):
    import os
    import platform
    import subprocess
    print(f"Python   : {sys.version.split()[0]} ({sys.executable})")
    print(f"OS       : {platform.platform()}")
    java_home = os.environ.get("JAVA_HOME")
    print(f"JAVA_HOME: {java_home}")
    java = shutil.which("java") or (java_home and os.path.join(java_home, "bin", "java"))
    try:
        out = subprocess.run([java, "-version"], capture_output=True, text=True).stderr.splitlines()[0]
        print(f"Java     : {out}")
    except Exception:  # noqa: BLE001
        sys.exit("Java introuvable : installez Java 17 et definissez JAVA_HOME (voir docs/INSTALLATION.md)")
    import pyspark
    print(f"PySpark  : {pyspark.__version__}")
    from .spark_session import build_spark, resolve_sink
    spark = build_spark(settings, "check")
    print(f"Spark OK : {spark.range(1_000_000).selectExpr('sum(id)').collect()[0][0]}")
    print(f"Ecriture : {resolve_sink(spark, settings)}")
    print(f"Spark UI : {spark.sparkContext.uiWebUrl}")
    spark.stop()
    print("Environnement pret.")


def cmd_generate(settings, args):
    from .data_generator import generate_dataset
    for spec in _datasets(settings, args.profile):
        t0 = time.perf_counter()
        path = generate_dataset(spec, settings["paths"]["raw_data"], seed=settings["experiment"]["seed"],
                                overwrite=args.overwrite)
        print(f"  {spec['name']:<6} {spec['rows']:>10,} lignes  {spec['format']:<7} "
              f"-> {path}  ({time.perf_counter() - t0:.1f}s)")


def cmd_experiment(settings, args):
    from .runner import run_experiments
    from .spark_session import build_spark
    spark = build_spark(settings, "experiment")
    n = args.configs or settings["experiment"]["configs_per_dataset"][args.profile]
    run_experiments(spark, settings, _datasets(settings, args.profile), n,
                    settings["experiment"]["repetitions"])
    spark.stop()


def cmd_train(settings, args):
    from .evaluate import make_charts
    from .model import train
    from .telemetry import load_runs
    runs = load_runs(settings["paths"]["telemetry"])
    if runs.empty:
        sys.exit("Pas d'historique : lancez d'abord 'experiment'")
    train(runs, settings["paths"]["models"], settings["paths"]["reports"])
    make_charts(settings)


def cmd_evaluate(settings, args):
    from .evaluate import evaluate
    from .spark_session import build_spark
    spark = build_spark(settings, "evaluate")
    evaluate(spark, settings, _datasets(settings, args.profile), repeats=args.repeats)
    spark.stop()


def cmd_optimize(settings, args):
    from .optimizer import adaptive_run
    from .spark_session import build_spark
    spark = build_spark(settings, "adaptive")
    for _ in range(args.runs):
        adaptive_run(spark, settings, args.dataset)
    spark.stop()


def cmd_all(settings, args):
    args.overwrite = False
    args.configs = None
    args.repeats = 1 if args.profile == "quick" else 2
    for step, fn in (("GENERATE", cmd_generate), ("EXPERIMENT", cmd_experiment),
                     ("TRAIN", cmd_train), ("EVALUATE", cmd_evaluate)):
        print(f"\n===== {step} =====")
        fn(settings, args)


def main(argv=None):
    p = argparse.ArgumentParser(prog="etl_optimizer", description="ML-Guided Adaptive ETL Optimizer")
    p.add_argument("--settings", default=None, help="chemin vers settings.yaml")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check", help="verifier Java / Spark / ecriture")
    g = sub.add_parser("generate", help="generer les jeux de donnees")
    g.add_argument("--profile", default="quick")
    g.add_argument("--overwrite", action="store_true")
    e = sub.add_parser("experiment", help="explorer des configs et journaliser")
    e.add_argument("--profile", default="quick")
    e.add_argument("--configs", type=int, default=None, help="nb de configs par jeu")
    sub.add_parser("train", help="entrainer le modele de prediction")
    v = sub.add_parser("evaluate", help="comparer ML vs defaut sur les jeux de test")
    v.add_argument("--profile", default="quick")
    v.add_argument("--repeats", type=int, default=2)
    o = sub.add_parser("optimize", help="run adaptatif (choix ML + feedback)")
    o.add_argument("--dataset", required=True)
    o.add_argument("--runs", type=int, default=1)
    a = sub.add_parser("all", help="generate + experiment + train + evaluate")
    a.add_argument("--profile", default="quick")
    args = p.parse_args(argv)
    settings = load_settings(args.settings)
    {"check": cmd_check, "generate": cmd_generate, "experiment": cmd_experiment,
     "train": cmd_train, "evaluate": cmd_evaluate, "optimize": cmd_optimize,
     "all": cmd_all}[args.cmd](settings, args)


if __name__ == "__main__":
    main()
