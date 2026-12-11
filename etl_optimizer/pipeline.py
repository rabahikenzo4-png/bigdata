"""Le pipeline ETL a optimiser (Extract -> Transform -> Load).

Extract   : lecture orders / customers / products (CSV ou Parquet)
Transform : nettoyage (doublons, valeurs manquantes/invalides), jointures,
            calcul du chiffre d'affaires, agregations, fonction fenetre
Load      : ecriture Parquet de deux tables analytiques
            - daily_sales    : CA par jour / pays / categorie
            - top_customers  : top 100 clients par pays
"""
from __future__ import annotations

import shutil
import time
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from .knobs import apply_config
from .profiler import detect_format, read_table


def _write(df, path: Path, sink: str) -> None:
    if sink == "noop":
        df.write.format("noop").mode("overwrite").save()
    else:
        df.write.mode("overwrite").parquet(str(path))


def run_pipeline(spark: SparkSession, dataset_path: Path, output_dir: Path,
                 cfg: dict, sink: str = "parquet") -> dict:
    """Execute l'ETL avec la configuration `cfg` et retourne les durees par phase."""
    apply_config(spark, cfg)
    spark.catalog.clearCache()
    dataset_path, output_dir = Path(dataset_path), Path(output_dir)
    if sink == "parquet" and output_dir.exists():
        shutil.rmtree(output_dir, ignore_errors=True)
    timings = {}
    t_start = time.perf_counter()

    # ---------------- EXTRACT ----------------
    fmt = detect_format(dataset_path)
    orders = read_table(spark, dataset_path, "orders", fmt)
    customers = read_table(spark, dataset_path, "customers", fmt)
    products = read_table(spark, dataset_path, "products", fmt)

    # ---------------- TRANSFORM ----------------
    orders_clean = (
        orders.dropDuplicates(["order_id"])
        .filter(F.col("quantity").isNotNull() & (F.col("quantity") > 0))
        .filter(F.col("status") != "CANCELLED")
        .withColumn("discount", F.when(F.col("discount") < 0, F.lit(0.0)).otherwise(F.col("discount")))
        .withColumn("order_date", F.to_date("order_ts"))
    )
    if cfg["repartition_before_join"]:
        orders_clean = orders_clean.repartition(int(cfg["shuffle_partitions"]), "customer_id")

    enriched = (
        orders_clean.join(customers, "customer_id", "left")
        .join(products, "product_id", "left")
        .withColumn("revenue", F.col("quantity") * F.col("unit_price") * (1 - F.col("discount")))
    )
    if cfg["cache_intermediate"]:
        enriched = enriched.cache()
        t0 = time.perf_counter()
        enriched.count()  # materialisation du cache
        timings["cache_seconds"] = round(time.perf_counter() - t0, 3)

    daily_sales = (
        enriched.groupBy("order_date", "country", "category")
        .agg(
            F.round(F.sum("revenue"), 2).alias("revenue"),
            F.count("*").alias("n_orders"),
            F.approx_count_distinct("customer_id").alias("n_customers"),
        )
    )

    w = Window.partitionBy("country").orderBy(F.col("total_revenue").desc())
    top_customers = (
        enriched.groupBy("customer_id", "customer_name", "country", "segment")
        .agg(
            F.round(F.sum("revenue"), 2).alias("total_revenue"),
            F.count("*").alias("n_orders"),
            F.max("order_date").alias("last_order"),
        )
        .withColumn("rank", F.row_number().over(w))
        .filter(F.col("rank") <= 100)
    )

    # ---------------- LOAD ----------------
    t0 = time.perf_counter()
    _write(daily_sales, output_dir / "daily_sales", sink)
    timings["load_daily_seconds"] = round(time.perf_counter() - t0, 3)
    t0 = time.perf_counter()
    _write(top_customers, output_dir / "top_customers", sink)
    timings["load_top_seconds"] = round(time.perf_counter() - t0, 3)

    if cfg["cache_intermediate"]:
        enriched.unpersist()
    timings["duration_seconds"] = round(time.perf_counter() - t_start, 3)
    return timings
