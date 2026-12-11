"""Profilage des donnees d'entree : les "features" donnees au modele ML.

Le profil doit etre peu couteux (metadonnees + echantillon), car il est
calcule AVANT chaque execution pour choisir la configuration.
"""
from __future__ import annotations

import os
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

DATA_SUFFIXES = (".parquet", ".csv")

FEATURE_NAMES = [
    "input_mb",
    "n_files",
    "est_rows",
    "dim_customers",
    "dim_products",
    "dim_mb",
    "key_skew_ratio",
    "top_key_share",
    "is_parquet",
    "avg_row_bytes",
    "cores",
]


def _dir_stats(path: Path) -> tuple[float, int]:
    files = [p for p in Path(path).rglob("*") if p.suffix in DATA_SUFFIXES]
    return sum(p.stat().st_size for p in files) / 1e6, len(files)


def detect_format(dataset_path: Path) -> str:
    sample = next((p for p in (Path(dataset_path) / "orders").iterdir() if p.suffix in DATA_SUFFIXES), None)
    if sample is None:
        raise FileNotFoundError(f"aucun fichier de donnees dans {dataset_path}/orders")
    return "parquet" if sample.suffix == ".parquet" else "csv"


def read_table(spark: SparkSession, dataset_path: Path, table: str, fmt: str) -> DataFrame:
    # On passe a Spark la LISTE des fichiers plutot que le dossier : sous Windows
    # sans winutils.exe, Hadoop ne sait pas lister un dossier (NativeIO.access0),
    # mais sait lire un fichier. Fonctionne a l'identique sous Linux/macOS.
    suffix = ".parquet" if fmt == "parquet" else ".csv"
    files = sorted(str(p) for p in (Path(dataset_path) / table).iterdir() if p.suffix == suffix)
    if not files:
        raise FileNotFoundError(f"aucun fichier {suffix} dans {Path(dataset_path) / table}")
    if fmt == "parquet":
        return spark.read.parquet(*files)
    return spark.read.option("header", "true").option("inferSchema", "true").csv(files)


def profile_dataset(spark: SparkSession, dataset_path: Path, sample_fraction: float = 0.05) -> dict:
    t0 = time.perf_counter()
    dataset_path = Path(dataset_path)
    fmt = detect_format(dataset_path)
    input_mb, n_files = _dir_stats(dataset_path / "orders")
    cust_mb, _ = _dir_stats(dataset_path / "customers")
    prod_mb, _ = _dir_stats(dataset_path / "products")

    orders = read_table(spark, dataset_path, "orders", fmt)
    sample = orders.select("customer_id").sample(fraction=sample_fraction, seed=7)
    key_counts = sample.groupBy("customer_id").count()
    stats = key_counts.agg(
        F.sum("count").alias("n"),
        F.max("count").alias("mx"),
        F.avg("count").alias("avg"),
    ).collect()[0]
    sample_rows = stats["n"] or 0
    est_rows = sample_rows / sample_fraction if sample_rows else 0
    skew_ratio = (stats["mx"] / stats["avg"]) if stats["avg"] else 1.0
    top_share = (stats["mx"] / sample_rows) if sample_rows else 0.0

    dim_customers = read_table(spark, dataset_path, "customers", fmt).count()
    dim_products = read_table(spark, dataset_path, "products", fmt).count()

    profile = {
        "input_mb": round(input_mb, 3),
        "n_files": n_files,
        "est_rows": int(est_rows),
        "dim_customers": dim_customers,
        "dim_products": dim_products,
        "dim_mb": round(cust_mb + prod_mb, 3),
        "key_skew_ratio": round(float(skew_ratio), 3),
        "top_key_share": round(float(top_share), 6),
        "is_parquet": int(fmt == "parquet"),
        "avg_row_bytes": round(input_mb * 1e6 / est_rows, 2) if est_rows else 0.0,
        "cores": os.cpu_count() or 1,
    }
    profile["profile_seconds"] = round(time.perf_counter() - t0, 3)
    return profile
