"""Creation de la SparkSession locale et detection du mode d'ecriture."""
from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession

_SINK_CACHE: str | None = None


def build_spark(settings: dict, app_name: str = "ML-Guided-ETL") -> SparkSession:
    # Spark doit utiliser le meme interpreteur Python que le driver (venv)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    sp = settings["spark"]
    tmp_dir = Path(settings["paths"]["spark_tmp"])
    tmp_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.appName(app_name)
        .master(sp.get("master", "local[*]"))
        .config("spark.driver.memory", sp.get("driver_memory", "4g"))
        .config("spark.ui.port", str(sp.get("ui_port", 4040)))
        .config("spark.local.dir", str(tmp_dir))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def resolve_sink(spark: SparkSession, settings: dict) -> str:
    """Retourne 'parquet' si Spark sait ecrire sur ce disque, sinon 'noop'.

    Sous Windows, l'ecriture de fichiers par Spark/Hadoop exige winutils.exe
    (HADOOP_HOME). Sans lui, on utilise le format "noop" de Spark : le plan
    complet (lecture, shuffle, jointures, agregations) est execute, seule
    l'ecriture finale est ignoree. Les mesures de performance restent valables.
    """
    global _SINK_CACHE
    wanted = settings["spark"].get("sink", "auto")
    if wanted in ("parquet", "noop"):
        return wanted
    if _SINK_CACHE:
        return _SINK_CACHE
    probe = Path(tempfile.mkdtemp(prefix="sinkprobe_", dir=settings["paths"]["spark_tmp"]))
    try:
        spark.range(5).write.mode("overwrite").parquet(str(probe / "t"))
        _SINK_CACHE = "parquet"
    except Exception:  # noqa: BLE001 - UnsatisfiedLinkError, HADOOP_HOME...
        _SINK_CACHE = "noop"
    return _SINK_CACHE
