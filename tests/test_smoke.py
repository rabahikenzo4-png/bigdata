"""Tests rapides : python -m pytest -q"""
import random

import pandas as pd
import pytest

from etl_optimizer.config import load_settings
from etl_optimizer.data_generator import generate_dataset
from etl_optimizer.knobs import all_configs, default_config, sample_configs
from etl_optimizer.model import MODEL_FEATURES, build_features


@pytest.fixture(scope="module")
def settings():
    return load_settings()


def test_config_space(settings):
    configs = all_configs(settings)
    assert len(configs) == 5 * 3 * 2 * 2 * 2
    assert default_config(settings) in configs
    sample = sample_configs(settings, 4, random.Random(0))
    assert sample[0] == default_config(settings) and len(sample) == 4


def test_generator(tmp_path):
    spec = {"name": "tiny", "rows": 1000, "customers": 50, "products": 10,
            "skew": 2.0, "format": "parquet", "files": 2}
    out = generate_dataset(spec, tmp_path)
    assert len(list((out / "orders").glob("*.parquet"))) == 2
    df = pd.read_parquet(out / "orders")
    assert len(df) == 1000 and df["customer_id"].max() < 50


def test_features(settings):
    row = {k: 1.0 for k in ["input_mb", "n_files", "est_rows", "dim_customers", "dim_products",
                            "dim_mb", "key_skew_ratio", "top_key_share", "is_parquet",
                            "avg_row_bytes", "cores"]}
    df = pd.DataFrame([{**row, **c} for c in all_configs(settings)[:3]])
    X = build_features(df)
    assert list(X.columns) == MODEL_FEATURES and X.notna().all().all()


def test_pipeline_end_to_end(settings, tmp_path):
    pytest.importorskip("pyspark")
    from etl_optimizer.pipeline import run_pipeline
    from etl_optimizer.profiler import profile_dataset
    from etl_optimizer.spark_session import build_spark, resolve_sink
    spec = {"name": "tiny", "rows": 5000, "customers": 100, "products": 20,
            "skew": 2.0, "format": "csv", "files": 2}
    out = generate_dataset(spec, tmp_path)
    spark = build_spark(settings, "test")
    prof = profile_dataset(spark, out, sample_fraction=0.5)
    assert prof["dim_customers"] == 100 and prof["is_parquet"] == 0
    t = run_pipeline(spark, out, tmp_path / "out", default_config(settings), sink=resolve_sink(spark, settings))
    assert t["duration_seconds"] > 0
