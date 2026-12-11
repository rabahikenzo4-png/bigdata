#!/usr/bin/env bash
# Installation sous Linux / macOS / WSL.
#   bash scripts/setup_linux_mac.sh
# Prerequis : Python 3.10-3.12 et Java 17
#   Ubuntu/WSL : sudo apt install -y python3-venv openjdk-17-jdk
#   macOS      : brew install python@3.12 openjdk@17
set -euo pipefail
cd "$(dirname "$0")/.."

command -v java >/dev/null || { echo "Java introuvable : installez openjdk-17 (voir en-tete du script)"; exit 1; }
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -m etl_optimizer check
echo "OK. Activez l'environnement avec : source .venv/bin/activate"
