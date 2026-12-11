"""Telemetrie : metriques Spark par execution + historique CSV des runs."""
from __future__ import annotations

import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession


def spark_metrics_for_group(spark: SparkSession, job_group: str) -> dict:
    """Interroge l'API REST de l'UI Spark pour les jobs d'un groupe donne.

    Retourne : nb de jobs/stages/taches, octets lus, octets de shuffle,
    octets deverses (spill) en memoire et sur disque.
    """
    sc = spark.sparkContext
    base = sc.uiWebUrl
    out = {"n_jobs": 0, "n_stages": 0, "n_tasks": 0, "input_bytes": 0,
           "shuffle_read_bytes": 0, "shuffle_write_bytes": 0,
           "memory_spilled_bytes": 0, "disk_spilled_bytes": 0}
    if not base:
        return out
    api = f"{base}/api/v1/applications/{sc.applicationId}"
    try:
        with urllib.request.urlopen(f"{api}/jobs", timeout=5) as r:
            jobs = [j for j in json.load(r) if j.get("jobGroup") == job_group]
        stage_ids = {s for j in jobs for s in j.get("stageIds", [])}
        with urllib.request.urlopen(f"{api}/stages", timeout=5) as r:
            stages = [s for s in json.load(r) if s["stageId"] in stage_ids and s.get("status") == "COMPLETE"]
    except Exception:  # noqa: BLE001 - l'UI peut etre indisponible
        return out
    out["n_jobs"] = len(jobs)
    out["n_stages"] = len(stages)
    for s in stages:
        out["n_tasks"] += s.get("numCompleteTasks", 0)
        out["input_bytes"] += s.get("inputBytes", 0)
        out["shuffle_read_bytes"] += s.get("shuffleReadBytes", 0)
        out["shuffle_write_bytes"] += s.get("shuffleWriteBytes", 0)
        out["memory_spilled_bytes"] += s.get("memoryBytesSpilled", 0)
        out["disk_spilled_bytes"] += s.get("diskBytesSpilled", 0)
    return out


def append_run(csv_path: Path, record: dict) -> None:
    csv_path = Path(csv_path)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    record = {"timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"), **record}
    new = pd.DataFrame([record])
    if csv_path.exists():
        old = pd.read_csv(csv_path)
        new = pd.concat([old, new], ignore_index=True)
    new.to_csv(csv_path, index=False)


def load_runs(csv_path: Path) -> pd.DataFrame:
    csv_path = Path(csv_path)
    if not csv_path.exists():
        return pd.DataFrame()
    return pd.read_csv(csv_path)
