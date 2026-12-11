"""Execution instrumentee d'un run ETL + campagne d'experiences."""
from __future__ import annotations

import random
import uuid
from pathlib import Path

from pyspark.sql import SparkSession

from .config import is_test_dataset
from .knobs import KNOB_NAMES, config_key, sample_configs
from .pipeline import run_pipeline
from .profiler import profile_dataset
from .spark_session import resolve_sink
from .telemetry import append_run, spark_metrics_for_group

_PROFILE_CACHE: dict[str, dict] = {}


def get_profile(spark: SparkSession, settings: dict, dataset: str) -> dict:
    if dataset not in _PROFILE_CACHE:
        _PROFILE_CACHE[dataset] = profile_dataset(spark, Path(settings["paths"]["raw_data"]) / dataset)
    return _PROFILE_CACHE[dataset]


def execute_run(spark: SparkSession, settings: dict, dataset: str, cfg: dict,
                mode: str, extra: dict | None = None) -> dict:
    """Profile + execute + mesure + journalise un run. Retourne l'enregistrement."""
    profile = get_profile(spark, settings, dataset)
    run_id = uuid.uuid4().hex[:10]
    sink = resolve_sink(spark, settings)
    spark.sparkContext.setJobGroup(run_id, f"{mode}:{dataset}")
    record = {"run_id": run_id, "mode": mode, "dataset": dataset,
              "is_test": int(is_test_dataset(dataset, settings)), "sink": sink,
              "config_key": config_key(cfg)}
    record.update({k: (int(v) if isinstance(v, bool) else v) for k, v in cfg.items() if k in KNOB_NAMES})
    record.update(profile)
    try:
        timings = run_pipeline(spark, Path(settings["paths"]["raw_data"]) / dataset,
                               Path(settings["paths"]["output"]) / dataset, cfg, sink=sink)
        record.update(timings)
        record["status"] = "OK"
    except Exception as exc:  # noqa: BLE001 - un run qui echoue est une info utile
        record["status"] = "FAILED"
        record["error"] = str(exc).splitlines()[0][:200]
        record["duration_seconds"] = None
    finally:
        spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
    record.update(spark_metrics_for_group(spark, run_id))
    if extra:
        record.update(extra)
    append_run(settings["paths"]["telemetry"], record)
    return record


def run_experiments(spark: SparkSession, settings: dict, datasets: list[dict],
                    configs_per_dataset: int, repetitions: int = 1, log=print) -> None:
    """Explore l'espace des configurations pour construire l'historique d'entrainement."""
    rng = random.Random(settings["experiment"]["seed"])
    # run de "chauffe" : la JVM/le JIT rendent le tout premier run plus lent
    if datasets:
        execute_run(spark, settings, datasets[0]["name"], sample_configs(settings, 1, rng)[0],
                    mode="warmup")
    total = len(datasets) * configs_per_dataset * repetitions
    done = 0
    for spec in datasets:
        configs = sample_configs(settings, configs_per_dataset, rng)
        for cfg in configs:
            for rep in range(repetitions):
                rec = execute_run(spark, settings, spec["name"], cfg, mode="explore",
                                  extra={"repetition": rep})
                done += 1
                log(f"[{done}/{total}] {spec['name']:<6} {rec['status']:<6} "
                    f"{rec.get('duration_seconds') or float('nan'):>7.2f}s  {rec['config_key']}")
