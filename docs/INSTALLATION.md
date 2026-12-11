# Guide d'installation — pour faire tourner le projet sur un autre PC

Trois options. **Choisissez-en une seule.**

| Option | Pour qui | Difficulté |
|---|---|---|
| A. Windows, script automatique | la plupart d'entre nous | facile |
| B. Linux / macOS / WSL | si vous êtes sous Linux ou Mac | facile |
| C. Docker | si vous ne voulez rien installer d'autre que Docker | moyen (Docker gourmand en RAM) |

## Configuration minimale

| | Minimum | Conseillé |
|---|---|---|
| RAM | 8 Go | 12-16 Go |
| CPU | 4 cœurs | 4 cœurs / 8 threads ou plus |
| Disque libre | 5 Go | 10 Go |
| OS | Windows 10/11, Ubuntu 20+, macOS 12+ | — |

> Le projet utilise Spark en **mode local** (`local[*]`) : pas besoin de cluster, Spark
> utilise tous les cœurs de votre PC.

## Logiciels nécessaires

| Logiciel | Version | Pourquoi |
|---|---|---|
| **Python** | 3.10, 3.11 ou 3.12 (⚠ pas 3.13 avec PySpark 3.5) | langage du projet |
| **Java JDK** | **17** (Eclipse Temurin conseillé) | Spark tourne sur la JVM |
| **Git** | n'importe laquelle | cloner le dépôt |
| Bibliothèques Python | voir `requirements.txt` | PySpark, pandas, scikit-learn, streamlit… |

---

## Option A — Windows (script automatique)

### 1. Installer Python et Git (si absents)

Ouvrez **PowerShell** et vérifiez :

```powershell
python --version
```

```powershell
git --version
```

S'il manque quelque chose :

```powershell
winget install Python.Python.3.12
```

```powershell
winget install Git.Git
```

Fermez et rouvrez PowerShell après l'installation.

### 2. Cloner le projet

```powershell
git clone https://github.com/rabahikenzo4-png/bigdata.git
```

```powershell
cd bigdata
```

### 3. Lancer le script d'installation

Il installe Java 17 (si absent), crée un environnement virtuel et installe les
bibliothèques. Par défaut dans `C:\Users\<vous>\BigDataTools`. Pour utiliser un autre
disque (ex. `D:`), ajoutez `-InstallDir` :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\setup_windows.ps1 -InstallDir D:\BigDataTools
```

L'installation prend 5 à 15 minutes avec une bonne connexion (PySpark pèse ~300 Mo). À la fin vous devez voir
`Environnement prêt.`

### 4. Activer l'environnement (à chaque nouvelle fenêtre PowerShell)

```powershell
D:\BigDataTools\venv-etl\Scripts\Activate.ps1
```

Si PowerShell refuse (« l'exécution de scripts est désactivée ») :

```powershell
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
```

### Mettre les données sur un autre disque (conseillé si le projet est dans OneDrive)

Par défaut, les données générées (`data/`, `models/`, `reports/`, `tmp/`) sont créées dans
le dossier du projet. Le profil `full` peut occuper plusieurs Go. Si le projet est dans
OneDrive, ces fichiers seraient envoyés dans le cloud. Pour les mettre ailleurs :

```powershell
[Environment]::SetEnvironmentVariable("ETL_WORK_DIR", "D:\BigDataTools\work", "User")
```

Puis fermez et rouvrez PowerShell.

### Installation manuelle (si le script échoue)

1. Java 17 : `winget install EclipseAdoptium.Temurin.17.JDK` (ou télécharger sur
   <https://adoptium.net>), puis définir `JAVA_HOME` vers le dossier du JDK.
2. `python -m venv .venv` puis `.venv\Scripts\Activate.ps1`
3. `pip install -r requirements.txt`
4. `python -m etl_optimizer check`

### Note Windows : `winutils.exe` n'est PAS nécessaire

Sous Windows, Spark ne peut pas écrire de fichiers sans l'utilitaire Hadoop `winutils.exe`.
Le projet contourne cela automatiquement :
- les données sont générées avec **pyarrow** (pas Spark) ;
- en sortie, si l'écriture Spark échoue, le pipeline utilise le format `noop` de Spark
  (tout le calcul est exécuté, seule l'écriture finale est ignorée) — les mesures de temps
  restent valables. `python -m etl_optimizer check` affiche `Ecriture : parquet` ou `noop`.

---

## Option B — Linux / macOS / WSL

```bash
# Ubuntu / Debian / WSL
sudo apt update && sudo apt install -y git python3-venv openjdk-17-jdk
# macOS (Homebrew)
brew install git python@3.12 openjdk@17

git clone https://github.com/rabahikenzo4-png/bigdata.git
cd bigdata
bash scripts/setup_linux_mac.sh
source .venv/bin/activate
```

---

## Option C — Docker

Prérequis : Docker Desktop lancé (allouez-lui au moins 6 Go de RAM dans ses paramètres).

```powershell
git clone https://github.com/rabahikenzo4-png/bigdata.git
```

```powershell
cd bigdata
```

```powershell
docker compose build
```

```powershell
docker compose run --rm etl python -m etl_optimizer all --profile quick
```

```powershell
docker compose up dashboard
```

Puis ouvrez <http://localhost:8501>.

---

## Utilisation (après installation)

Toujours depuis le dossier `bigdata`, environnement activé.

| Commande | Ce qu'elle fait | Durée (PC portable i7) |
|---|---|---|
| `python -m etl_optimizer check` | vérifie Java, Spark, écriture | 30 s |
| `python -m etl_optimizer all --profile quick` | tout le pipeline sur de petits jeux | ~30 min |
| `python -m etl_optimizer all --profile full` | version complète pour le rapport | plusieurs heures (à lancer le soir) |
| `python -m etl_optimizer generate --profile full` | génère seulement les données | 1-2 min |
| `python -m etl_optimizer experiment --profile full` | campagne d'exploration | la plus longue |
| `python -m etl_optimizer train` | entraîne le modèle | < 1 min |
| `python -m etl_optimizer evaluate --profile full` | ML vs Spark par défaut | ~10 min |
| `python -m etl_optimizer optimize --dataset d05 --runs 5` | boucle adaptative | ~1 min |
| `streamlit run dashboard/app.py` | tableau de bord | — |
| `python -m pytest -q` | tests | 1 min |

Pendant qu'un run tourne, l'interface Spark est visible sur <http://localhost:4040>.

---

## Problèmes fréquents

| Erreur | Solution |
|---|---|
| `JAVA_HOME is not set` / `Java gateway process exited` | Java 17 absent ou `JAVA_HOME` mal défini. Vérifiez `java -version` puis rouvrez le terminal. |
| `Python worker failed to connect back` | Utilisez Python ≤ 3.12 et lancez les commandes **depuis le venv activé**. |
| `OutOfMemoryError` / PC qui rame | Baissez `driver_memory` à `2g` dans `config/settings.yaml`, fermez Chrome, utilisez le profil `quick`. |
| Port 4040 occupé | Un autre Spark tourne ; Spark prendra 4041 automatiquement. |
| `ModuleNotFoundError: etl_optimizer` | Lancez la commande depuis la racine du dossier `bigdata`. |
| Durées très variables | Fermez les autres programmes, branchez le PC sur secteur (mode performance). |
