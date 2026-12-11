# ML-Guided Adaptive ETL Optimizer

Projet du module **Big Data** — Master 2 Analyse et Science des Données.

Un pipeline ETL **PySpark** dont les paramètres d'exécution (partitions de shuffle,
broadcast join, Adaptive Query Execution, cache, repartitionnement) sont **choisis par un
modèle de Machine Learning** entraîné sur l'historique des exécutions, et qui
**s'améliore à chaque exécution** (boucle de rétroaction ε-greedy + ré-entraînement).

```
 données ─▶ Profileur ─▶ Modèle ML (durée prédite des 120 configs) ─▶ meilleure config ─▶ ETL Spark ─▶ sorties
                              ▲                                                              │
                              └──────────── télémétrie (durée, shuffle, spill) ◀─────────────┘
```

## Démarrage rapide

1. Installer (voir **[docs/INSTALLATION.md](docs/INSTALLATION.md)**) — Windows :
   ```powershell
   powershell -ExecutionPolicy Bypass -File scripts\setup_windows.ps1 -InstallDir D:\BigDataTools
   ```
2. Tout lancer sur de petits jeux (~5-10 min) :
   ```powershell
   python -m etl_optimizer all --profile quick
   ```
3. Voir les résultats :
   ```powershell
   streamlit run dashboard/app.py
   ```

## Documentation

- **[docs/PLAN.md](docs/PLAN.md)** — plan du projet en 9 phases, expliquées.
- **[docs/INSTALLATION.md](docs/INSTALLATION.md)** — installation pas à pas (Windows, Linux/Mac, Docker), commandes, dépannage.

## Structure

```
bigdata/
├── config/settings.yaml        # jeux de données, espace des knobs, chemins, Spark
├── etl_optimizer/
│   ├── __main__.py             # CLI : check / generate / experiment / train / evaluate / optimize / all
│   ├── data_generator.py       # données synthétiques (taille, skew, format paramétrables)
│   ├── pipeline.py             # l'ETL : extract → clean → join → aggregate → load
│   ├── knobs.py                # espace des paramètres Spark + application
│   ├── profiler.py             # features des données (taille, skew, format…)
│   ├── telemetry.py            # métriques Spark (API REST) + historique CSV
│   ├── runner.py               # exécution instrumentée + campagne d'exploration
│   ├── model.py                # modèles ML (Ridge / RF / GBM), GroupKFold
│   ├── optimizer.py            # recommandation + boucle adaptative
│   └── evaluate.py             # ML vs Spark par défaut + graphiques
├── dashboard/app.py            # tableau de bord Streamlit
├── tests/                      # tests pytest
├── scripts/                    # scripts d'installation
├── docker/ + docker-compose.yml
└── docs/                       # plan + guide d'installation
```

Les dossiers `data/`, `models/`, `reports/`, `tmp/` sont créés à l'exécution.

## Technologies

Apache Spark 3.5 (PySpark) · Java 17 · Python 3.12 · pandas / pyarrow · scikit-learn ·
Streamlit / Plotly · Docker (optionnel)
