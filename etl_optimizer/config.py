"""Chargement de la configuration (config/settings.yaml)."""
from __future__ import annotations

import os
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SETTINGS = ROOT / "config" / "settings.yaml"


def load_settings(path: str | Path | None = None) -> dict:
    path = Path(path) if path else DEFAULT_SETTINGS
    with open(path, encoding="utf-8") as fh:
        settings = yaml.safe_load(fh)
    # chemins relatifs -> absolus par rapport au dossier de travail.
    # Par defaut : la racine du projet. La variable d'environnement
    # ETL_WORK_DIR permet de mettre les donnees ailleurs (ex. D:\BigDataTools\work),
    # utile si le projet est dans OneDrive ou sur un disque presque plein.
    base = Path(os.environ.get("ETL_WORK_DIR", ROOT))
    for key, value in settings["paths"].items():
        p = Path(value)
        settings["paths"][key] = p if p.is_absolute() else base / p
    return settings


def is_test_dataset(name: str, settings: dict) -> bool:
    return any(name.startswith(p) for p in settings.get("test_prefixes", []))
