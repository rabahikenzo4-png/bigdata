# Plan de réalisation — ML-Guided Adaptive ETL Optimizer

> Module Big Data — Master 2 Analyse et Science des Données

## 0. L'idée en une phrase

Un pipeline ETL Spark a des dizaines de paramètres (nombre de partitions de shuffle,
seuil de *broadcast join*, AQE, cache, repartitionnement…). Les valeurs par défaut de
Spark sont génériques : elles ne sont optimales ni pour 200 000 lignes ni pour 50 millions,
ni pour des données uniformes ni pour des données très déséquilibrées (*skew*).
**Le projet apprend, à partir de l'historique des exécutions, un modèle qui prédit le
temps d'exécution d'une configuration, puis choisit automatiquement la meilleure
configuration pour chaque nouveau jeu de données — et continue d'apprendre à chaque run.**

```
            ┌────────────┐   features   ┌──────────────┐  config optimale  ┌───────────┐
 données ──▶│ Profileur  │─────────────▶│ Modèle ML    │──────────────────▶│ ETL Spark │──▶ sorties
            └────────────┘              │ (durée prédite│                   └─────┬─────┘
                                        │ par config)  │◀── ré-entraînement ─────┘
                                        └──────────────┘    (télémétrie : durée,
                                                             shuffle, spill…)
```

C'est une forme de **« learned query optimization »** (cf. travaux Bao, Neo, AutoSpark,
CherryPick, Microsoft Peregrine/Autotoken) appliquée à un ETL.

---

## Phase 1 — Cadrage et état de l'art (semaine 1)

**Objectif :** comprendre le problème et justifier l'approche dans le rapport.

- Rappels : architecture Spark (driver, executors, DAG, stages, tâches), *shuffle*,
  *broadcast hash join* vs *sort-merge join*, *Adaptive Query Execution* (AQE), cache.
- Pourquoi les valeurs par défaut sont sous-optimales : `spark.sql.shuffle.partitions=200`
  est trop élevé pour de petites données (surcoût d'ordonnancement) et trop faible pour
  de grosses (spill sur disque).
- État de l'art : optimisation par règles (Catalyst), par coûts (CBO), par apprentissage
  (Bao, Neo), auto-tuning de configuration (OtterTune, CherryPick, BestConfig).
- Définir précisément : les **knobs** contrôlés, les **features** observées, la **métrique**
  à minimiser (durée d'exécution), le **protocole d'évaluation**.

**Livrable :** chapitre « Contexte et état de l'art » du rapport.

---

## Phase 2 — Environnement et données (semaine 1-2)

**Objectif :** disposer d'un environnement Spark reproductible et de jeux de données variés.

- Installation : Java 17, Python 3.12, PySpark 3.5 en mode `local[*]` (voir
  [INSTALLATION.md](INSTALLATION.md)).
- **Générateur de données synthétiques** (`etl_optimizer/data_generator.py`) — schéma en
  étoile e-commerce :
  - `orders` (table de faits) : volume paramétrable, **skew** paramétrable sur `customer_id`,
    données « sales » volontairement injectées (2 % de quantités nulles, 1 % de remises
    négatives, 1 % de doublons) ;
  - `customers`, `products` (dimensions) ;
  - formats CSV ou Parquet, nombre de fichiers variable.
- Pourquoi du synthétique ? On contrôle chaque caractéristique (taille, skew, format) ⇒ on
  peut couvrir l'espace et mesurer son effet. *(Extension : ajouter un vrai jeu, ex. NYC
  Taxi ou TPC-H, pour valider.)*

**Livrable :** `python -m etl_optimizer generate --profile full` → 15 jeux de 200 k à 5 M lignes.

---

## Phase 3 — Pipeline ETL de référence (semaine 2)

**Objectif :** un ETL réaliste dont les performances dépendent des paramètres.

`etl_optimizer/pipeline.py` :

| Étape | Opérations | Paramètres qui jouent |
|---|---|---|
| **Extract** | lecture CSV/Parquet des 3 tables | format, nb de fichiers |
| **Transform 1** | dédoublonnage, filtrage nulls/annulés, correction remises | `shuffle_partitions` |
| **Transform 2** | jointures orders ⨝ customers ⨝ products, calcul du CA | `broadcast_threshold_mb`, `repartition_before_join`, AQE (skew join) |
| **Transform 3** | agrégation jour × pays × catégorie ; top 100 clients/pays (fonction fenêtre) | `shuffle_partitions`, AQE (coalesce), `cache_intermediate` |
| **Load** | écriture Parquet de `daily_sales` et `top_customers` | — |

**Knobs** (espace de 5 × 3 × 2 × 2 × 2 = **120 configurations**) :
`shuffle_partitions ∈ {8,16,32,64,200}`, `broadcast_threshold_mb ∈ {off,10,64}`,
`aqe_enabled`, `cache_intermediate`, `repartition_before_join`.

**Livrable :** pipeline qui tourne avec n'importe quelle configuration.

---

## Phase 4 — Instrumentation et télémétrie (semaine 3)

**Objectif :** mesurer chaque exécution et construire la base d'apprentissage.

- **Profileur** (`profiler.py`) — calculé *avant* l'exécution, à faible coût
  (métadonnées + échantillon de 5 %) : taille en Mo, nb de fichiers, nb de lignes estimé,
  taille des dimensions, **ratio de skew** (fréquence max / moyenne de la clé de jointure),
  part de la clé la plus fréquente, format, octets/ligne, nb de cœurs.
- **Télémétrie** (`telemetry.py`) — après l'exécution : durée totale et par phase, et via
  l'API REST de Spark UI : nb de jobs/stages/tâches, octets lus, octets de shuffle,
  **spill** mémoire/disque.
- Chaque run = une ligne dans `data/telemetry/runs.csv` (features + config + mesures).

**Livrable :** historique d'exécution exploitable (dataset du ML).

---

## Phase 5 — Campagne d'exploration (semaine 3-4)

**Objectif :** générer les données d'entraînement.

- Pour chaque jeu : la config par défaut + N configurations tirées au hasard
  (`python -m etl_optimizer experiment --profile full`).
- Run de « chauffe » pour neutraliser le démarrage de la JVM.
- Analyse exploratoire (dashboard, onglet *Exploration*) : effet de chaque knob, interactions
  (ex. peu de partitions = bien pour petits jeux, mal pour gros ; broadcast utile si
  dimension petite).
- Option : répétitions pour estimer le bruit de mesure.

**Livrable :** ~200 runs (profil `full`) ; figures d'analyse exploratoire pour le rapport.

---

## Phase 6 — Modélisation ML (semaine 4-5)

**Objectif :** prédire `durée = f(profil des données, configuration)`.

- **Formulation** : régression sur `log(durée)` (les durées varient d'un ordre de grandeur).
  Variables construites : `log_rows`, `rows_per_partition`, `dim_fits_broadcast`…
- **Modèles comparés** : Ridge (baseline linéaire), Random Forest, Gradient Boosting.
- **Validation** : `GroupKFold` **groupé par jeu de données** → on mesure la capacité à
  généraliser à des données jamais vues (et non à mémoriser).
- **Métriques** : MAE (s), MAPE (%), R² ; importance des variables par permutation.
- Pourquoi un modèle de *coût* plutôt qu'un classifieur « meilleure config » ? Il exploite
  tous les runs (pas seulement le meilleur), et permet de classer les 120 configurations,
  y compris celles jamais essayées.

**Livrable :** `models/duration_model.joblib`, `reports/cv_scores.csv`, figures.

---

## Phase 7 — Optimiseur adaptatif (semaine 5-6)

**Objectif :** la boucle « profiler → prédire → choisir → exécuter → apprendre ».

`optimizer.py` :
1. profil du nouveau jeu ;
2. prédiction de la durée des 120 configurations ;
3. choix de la meilleure, **ou exploration** avec probabilité ε = 10 % (stratégie
   ε-greedy, compromis exploration/exploitation, comme un bandit manchot) ;
4. exécution, journalisation de la durée réelle vs prédite ;
5. **ré-entraînement** automatique toutes les `retrain_every` exécutions.

`python -m etl_optimizer optimize --dataset d05 --runs 5`

*(Extensions possibles : bandit UCB/Thompson, optimisation bayésienne, ajout de knobs
comme `spark.sql.files.maxPartitionBytes`, la compression ou la mémoire.)*

---

## Phase 8 — Évaluation expérimentale (semaine 6)

**Objectif :** prouver que l'approche apporte un gain.

Sur les jeux de **test** (préfixe `t_`, jamais utilisés pour l'entraînement) :

| Stratégie | Description |
|---|---|
| Spark par défaut | 200 partitions, broadcast 10 Mo, AQE activé |
| **ML-guided** | config recommandée par le modèle |
| Meilleure observée | meilleure config trouvée par l'exploration (≈ oracle) |

- **Speedup** = durée défaut / durée ML (> 1 = le ML gagne)
- **Regret** = durée ML / meilleure durée (1,0 = choix parfait)
- Coût du profilage (`profile_seconds`) à mettre en regard du gain.

`python -m etl_optimizer evaluate --profile full` → `reports/evaluation.csv` + graphiques.

---

## Phase 9 — Visualisation et restitution (semaine 7)

- **Dashboard Streamlit** (`streamlit run dashboard/app.py`) : KPIs, comparaison
  défaut/ML, effet des knobs, prédit vs réel, importance des variables, historique.
- **Rapport** (plan suggéré) : introduction → état de l'art → architecture → données →
  pipeline → méthodologie ML → résultats → limites → perspectives.
- **Soutenance** : démo live (`optimize` sur un nouveau jeu + dashboard).

**Limites à discuter honnêtement** : mode local (une seule machine, pas de vrai cluster),
données synthétiques, bruit de mesure, espace de knobs restreint, coût de l'exploration
initiale (« cold start »).

---

## Planning récapitulatif

| Semaine | Phases | Résultat |
|---|---|---|
| 1 | 1, 2 | état de l'art, environnement prêt |
| 2 | 2, 3 | données générées, pipeline ETL |
| 3 | 4, 5 | télémétrie, début de l'exploration |
| 4 | 5, 6 | historique complet, premiers modèles |
| 5 | 6, 7 | modèle final, optimiseur adaptatif |
| 6 | 8 | évaluation, figures |
| 7 | 9 | dashboard, rapport, soutenance |

## Répartition possible en équipe

- **Data engineer** : générateur, pipeline, Docker.
- **Performance / Spark** : knobs, télémétrie, campagne d'exploration.
- **Data scientist** : features, modèles, validation, optimiseur.
- **Restitution** : dashboard, rapport, slides (tout le monde relit).
