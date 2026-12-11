"""ML-Guided Adaptive ETL Optimizer.

Un pipeline ETL PySpark dont les parametres d'execution (partitions de
shuffle, broadcast join, AQE, cache, repartition) sont choisis par un modele
de Machine Learning entraine sur l'historique des executions precedentes.
"""

__version__ = "1.0.0"
