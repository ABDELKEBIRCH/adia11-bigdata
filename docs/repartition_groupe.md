## Repartition du projet en 4 parties (proposition)

Ce decoupage sert a rendre les contributions individuelles visibles dans Git tout en gardant une architecture coherente.

### Partie la plus importante (ta partie) : Coeur pipeline Spark + Lakehouse + ML

Responsable: Abdelkebir

Objectif:
- garantir la qualite et la fiabilite de la chaine de transformation de bout en bout;
- produire les tables Silver/Gold fiables pour le dashboard;
- piloter la partie intelligence (clustering) et son suivi d'experiences.

Fichiers principaux:
- `spark/jobs/common.py`
- `spark/jobs/02_bronze_to_silver_hudi.py`
- `spark/jobs/03_silver_to_gold_hudi.py`
- `spark/jobs/04_ml_job_clusters.py`
- `spark/jobs/ml_pipeline.py`
- `spark/jobs/tracking.py`
- `spark/jobs/data_catalog.py`

Livrables attendus pour cette partie:
- pipeline Silver/Gold stable et reproductible;
- sorties ML coherentes (clusters, metriques silhouette, artefacts);
- verification de qualite de schema et de lignage;
- documentation technique associee dans `README.md` et `docs/rapport_final.md`.

### Partie 1 : Ingestion et streaming (ajoutee a ta contribution)

Responsable: Abdelkebir

Fichiers:
- `producer/`
- `spark/jobs/01_stream_kafka_to_bronze.py`

### Partie 2 : Orchestration + Qualite + Dashboard

Fichiers:
- `airflow/`
- `spark/jobs/05_quality_check.py`
- `dashboard/`

### Partie 3 : DevEx, tests, CI, packaging soutenance

Fichiers:
- `tests/`
- `.github/workflows/ci.yml`
- `notebooks/`
- `docs/`
- `docker-compose.yml`

### Regles de travail

- Une branche par membre.
- Pas de push direct sur `main`.
- Pull Request obligatoire vers `main`.
- Eviter les modifications simultanees du meme fichier.
