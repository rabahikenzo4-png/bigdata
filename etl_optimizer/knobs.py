"""Espace des parametres ("knobs") de l'ETL et application a Spark."""
from __future__ import annotations

import itertools
import random

from pyspark.sql import SparkSession

KNOB_NAMES = [
    "shuffle_partitions",
    "broadcast_threshold_mb",
    "aqe_enabled",
    "cache_intermediate",
    "repartition_before_join",
]


def all_configs(settings: dict) -> list[dict]:
    """Produit cartesien de toutes les valeurs de knobs (espace de recherche)."""
    space = settings["knobs"]
    values = [space[k] for k in KNOB_NAMES]
    return [dict(zip(KNOB_NAMES, combo)) for combo in itertools.product(*values)]


def default_config(settings: dict) -> dict:
    return {k: settings["default_config"][k] for k in KNOB_NAMES}


def sample_configs(settings: dict, n: int, rng: random.Random) -> list[dict]:
    """Echantillon de configurations : toujours la config par defaut + n-1 au hasard."""
    configs = all_configs(settings)
    default = default_config(settings)
    others = [c for c in configs if c != default]
    rng.shuffle(others)
    return [default] + others[: max(0, n - 1)]


def config_key(cfg: dict) -> str:
    return "|".join(f"{k}={cfg[k]}" for k in KNOB_NAMES)


def apply_config(spark: SparkSession, cfg: dict) -> None:
    """Applique les knobs a la session Spark (parametres modifiables a chaud)."""
    spark.conf.set("spark.sql.shuffle.partitions", int(cfg["shuffle_partitions"]))
    thr = int(cfg["broadcast_threshold_mb"])
    thr_bytes = -1 if thr < 0 else thr * 1024 * 1024
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", thr_bytes)
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", thr_bytes)
    aqe = "true" if cfg["aqe_enabled"] else "false"
    spark.conf.set("spark.sql.adaptive.enabled", aqe)
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", aqe)
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", aqe)
