"""Generation de jeux de donnees synthetiques (schema en etoile e-commerce).

Tables produites pour chaque jeu :
  orders    (table de faits, volumineuse, avec donnees "sales" a nettoyer)
  customers (dimension)
  products  (dimension)

La generation se fait avec numpy + pyarrow (sans Spark) : rapide, faible
memoire (ecriture par blocs) et fonctionne sur tous les OS.
"""
from __future__ import annotations

import json
import zlib
import shutil
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

COUNTRIES = np.array(["DZ", "FR", "MA", "TN", "ES", "DE", "IT", "US", "CA", "UK"])
SEGMENTS = np.array(["CONSUMER", "CORPORATE", "SMALL_BUSINESS"])
CATEGORIES = np.array(["ELECTRONICS", "BOOKS", "FASHION", "HOME", "SPORT", "BEAUTY", "FOOD", "TOYS"])
STATUSES = np.array(["DELIVERED", "SHIPPED", "PENDING", "CANCELLED", "RETURNED"])
STATUS_P = np.array([0.6, 0.2, 0.1, 0.06, 0.04])
BASE_TS = np.datetime64("2025-01-01T00:00:00")


def _write(table: pa.Table, path: Path, fmt: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if fmt == "parquet":
        pq.write_table(table, path.with_suffix(".parquet"), compression="snappy")
    elif fmt == "csv":
        pacsv.write_csv(table, path.with_suffix(".csv"))
    else:
        raise ValueError(f"format inconnu: {fmt}")


def _customers(n: int, rng: np.random.Generator) -> pa.Table:
    ids = np.arange(n, dtype=np.int64)
    return pa.table({
        "customer_id": ids,
        "customer_name": pa.array([f"cust_{i}" for i in ids]),
        "country": COUNTRIES[rng.integers(0, len(COUNTRIES), n)],
        "segment": SEGMENTS[rng.integers(0, len(SEGMENTS), n)],
        "signup_date": (np.datetime64("2026-01-01") - rng.integers(0, 2000, n).astype("timedelta64[D]")),
    })


def _products(n: int, rng: np.random.Generator) -> pa.Table:
    ids = np.arange(n, dtype=np.int64)
    return pa.table({
        "product_id": ids,
        "product_name": pa.array([f"prod_{i}" for i in ids]),
        "category": CATEGORIES[rng.integers(0, len(CATEGORIES), n)],
        "unit_price": np.round(rng.uniform(1, 500, n), 2),
    })


def _orders_chunk(start: int, n: int, n_customers: int, n_products: int,
                  skew: float, rng: np.random.Generator) -> pa.Table:
    # skew : u**skew concentre les valeurs pres de 0 -> quelques clients "chauds"
    cust = np.floor(rng.random(n) ** skew * n_customers).astype(np.int64)
    prod = rng.integers(0, n_products, n, dtype=np.int64)
    qty = rng.integers(1, 11, n).astype(np.float64)
    qty[rng.random(n) < 0.02] = np.nan               # 2 % de quantites manquantes
    disc = np.round(rng.uniform(0, 0.3, n), 2)
    disc[rng.random(n) < 0.01] = -0.5                # 1 % de remises invalides
    ts = BASE_TS + rng.integers(0, 365 * 24 * 3600, n).astype("timedelta64[s]")
    order_id = np.arange(start, start + n, dtype=np.int64)
    dup = rng.random(n) < 0.01                       # 1 % de doublons d'order_id
    order_id[dup] = np.maximum(order_id[dup] - 1, 0)
    return pa.table({
        "order_id": order_id,
        "customer_id": cust,
        "product_id": prod,
        "quantity": pa.array(qty, mask=np.isnan(qty)).cast(pa.int32()),
        "discount": disc,
        "order_ts": ts,
        "status": STATUSES[rng.choice(len(STATUSES), n, p=STATUS_P)],
    })


def generate_dataset(spec: dict, raw_dir: Path, seed: int = 42, overwrite: bool = False) -> Path:
    """Genere un jeu de donnees decrit par `spec` (voir settings.yaml)."""
    out = Path(raw_dir) / spec["name"]
    if out.exists() and not overwrite:
        return out
    if out.exists():
        shutil.rmtree(out)
    rng = np.random.default_rng(seed + zlib.crc32(spec["name"].encode()) % 10_000)
    fmt = spec.get("format", "parquet")

    _write(_customers(spec["customers"], rng), out / "customers" / "part-00000", fmt)
    _write(_products(spec["products"], rng), out / "products" / "part-00000", fmt)

    n_files = max(1, int(spec.get("files", 4)))
    rows = int(spec["rows"])
    per_file = int(np.ceil(rows / n_files))
    written = 0
    for i in range(n_files):
        n = min(per_file, rows - written)
        if n <= 0:
            break
        chunk = _orders_chunk(written, n, spec["customers"], spec["products"], spec["skew"], rng)
        _write(chunk, out / "orders" / f"part-{i:05d}", fmt)
        written += n

    with open(out / "_meta.json", "w", encoding="utf-8") as fh:
        json.dump(spec, fh, indent=2)
    return out
