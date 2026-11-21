# ADIA-11 — Analyse des offres d'emploi et des compétences

Projet Big Data (Master d'Excellence ADIA) : chaîne complète **sources → Kafka → Data Lake (Bronze) → Lakehouse Hudi (Silver / Gold) → Spark → Airflow → tableau de bord**, lancée par un seul `docker-compose.yml`.

![Architecture](docs/architecture.png)

## Lancement (une commande)

Prérequis : Docker + Docker Compose, ~6 Go de RAM libres, accès Internet au premier lancement (images et jars Spark).

```bash
docker compose up -d --build
```

| Service | URL | Identifiants |
|---|---|---|
| Tableau de bord Streamlit | http://localhost:8501 | – |
| Airflow | http://localhost:8080 | admin / admin |
| Kafka UI (topics, messages) | http://localhost:8082 | – |
| Console MinIO (Data Lake) | http://localhost:9001 | minioadmin / minioadmin |
| Spark UI du streaming | http://localhost:4040 | – |

### Déroulé de la démonstration
1. `docker compose up -d --build` puis `docker compose ps` : tous les services démarrent (le premier lancement télécharge les jars Hudi/S3A/Kafka, ~5 min).
2. **Kafka UI** → topic `offres` : les messages arrivent (backfill de 4 000 offres puis 3 msg/s).
3. **Console MinIO** → bucket `datalake` (créé automatiquement par le premier job Spark) → `bronze/offres/` : fichiers Parquet contenant le JSON brut.
4. **Airflow** → DAG `adia11_weekly_trends` → *Trigger DAG* : suivre les 7 tâches (Silver → qualité → Gold → MLlib → démo Hudi).
5. **MinIO** → `silver/offres/` et `gold/` : tables Hudi (dossier `.hoodie`, partitions `posted_month=…`).
6. **Streamlit** → rafraîchir : compétences, tendances, métiers, associations, clusters, qualité.
7. **Upsert / incrémental** : laisser tourner le producteur quelques minutes (il émet des mises à jour d'offres), relancer le DAG, lire la sortie de la tâche `hudi_incremental_demo` (commits, requête incrémentale, time travel).

Arrêt : `docker compose down` (ajouter `-v` pour supprimer les données).

## Structure du dépôt

```
docker-compose.yml          plateforme complète
producer/                   [Étudiant 1] source et ingestion Kafka
  producer.py                 producteur (génération ou rejeu d'un CSV Kaggle)
  job_generator.py            générateur d'offres réalistes, mises à jour, doublons, bruit
spark/
  submit.sh                   spark-submit avec Hudi + S3A + Kafka
  jobs/
    common.py                 [Étudiant 2] chemins du lac, session Spark, helpers Hudi
    01_stream_kafka_to_bronze.py   [Étudiant 1/2] Structured Streaming Kafka -> Bronze
    02_bronze_to_silver_hudi.py    [Étudiant 2] nettoyage + upsert Hudi (Silver)
    03_silver_to_gold_hudi.py      [Étudiant 3] agrégats Spark SQL -> Gold Hudi
    04_ml_job_clusters.py          [Étudiant 3] MLlib Word2Vec + KMeans
    05_quality_check.py            [Étudiant 4] contrôle qualité bloquant
    06_hudi_incremental_demo.py    [Étudiant 2] requête incrémentale et time travel
    transforms.py             parsing, nettoyage, compétences, agrégats (testables)
    ml_pipeline.py            pipeline MLlib
    skills_dictionary.py      dictionnaire de ~70 compétences, règles de métiers
airflow/                    [Étudiant 4] image Docker et DAG adia11_weekly_trends
dashboard/                  [Étudiant 4] application Streamlit
tests/                      tests Spark locaux (sans Docker)
docs/                       cahier des charges, rapport, guide de soutenance, schéma
```

La répartition ci-dessus suit celle du guide (E1 sources/Kafka, E2 lac/Hudi, E3 Spark, E4 Airflow/dashboard). Docker Compose et l'intégration finale sont faits ensemble.

## Note sur MinIO

MinIO a supprimé ses images Docker Hub (`minio/minio`, `minio/mc`). Le projet utilise donc `cgr.dev/chainguard/minio:latest` (téléchargeable sans compte). Si cette image devient indisponible, remplacer la ligne `image:` du service `minio` par une autre image compatible MinIO ou S3 (par exemple `pgsty/silo`, ou une image construite depuis les sources archivées de MinIO) ; le reste du projet n'a pas à changer, le bucket étant créé par le code (`ensure_bucket` dans `spark/jobs/common.py`).

## Données

Par défaut, le producteur **génère** des offres réalistes (13 métiers, 70 compétences, tendances sur 18 mois, mises à jour, doublons, bruit) : aucun compte requis.

Pour rejouer un vrai jeu de données (LinkedIn Job Postings ou Data Science Job Postings, Kaggle) :
1. Télécharger le CSV dans `producer/data/job_postings.csv`.
2. Dans `docker-compose.yml`, remplacer la commande du service `producer` par
   `["python", "producer.py", "--mode", "csv", "--csv-path", "/app/data/job_postings.csv", "--rate", "50"]`
   et ajouter le volume `./producer/data:/app/data`.

## Choix techniques en bref

- **Kafka (KRaft)** : pas de ZooKeeper, un seul conteneur ; clé = `job_id` pour garder l'ordre des versions d'une offre.
- **Bronze = JSON brut + métadonnées Kafka** : on ne perd rien, on peut tout rejouer.
- **Hudi Copy-on-Write** (`HUDI_TABLE_TYPE=MERGE_ON_READ` pour changer) : lectures simples et rapides, adapté à des tables Silver/Gold lues souvent et mises à jour par lots. `DefaultHoodieRecordPayload` + précombinaison sur `updated_at` : une version ancienne arrivée en retard n'écrase jamais une version récente.
- **Compétences par dictionnaire + regex à frontières de mots** : explicable, rapide, sans modèle ; `java` ≠ `javascript`, `sql` ≠ `postgresql`.
- **MLlib** : Tokenizer → StopWords (EN+FR) → Word2Vec → KMeans (cosinus), `k` choisi par silhouette.
- **Streamlit lit des copies Parquet « à plat »** du Gold (`gold_export/`) : le tableau de bord n'a pas besoin de Spark.
- **Spark en mode local** dans le conteneur (adapté à la taille des données et à une machine d'étudiant) ; passer `SPARK_MASTER=spark://…` suffit pour un vrai cluster.

## Tests

Sans Docker : `pip install pyspark==3.5.1 pytest && pytest -q tests/`
(`python tests/test_pipeline_local.py` affiche un résumé chiffré ; une sortie type est dans `docs/resultats_test_local.txt`.)

## Dépannage

- *Le tableau de bord affiche « zone Gold vide »* : le DAG n'a pas encore tourné ; le déclencher dans Airflow.
- *Tâche Spark lente au premier passage* : téléchargement des jars via Ivy (mis en cache dans le volume `ivy-cache`).
- *`check_bronze_not_empty` échoue* : attendre 1 à 2 minutes que `spark-streaming` ait écrit ses premiers fichiers (`docker compose logs -f spark-streaming`).
- *Manque de mémoire* : réduire `--backfill` du producteur ou fixer `SPARK_DRIVER_MEMORY=1g`.
- *Réinitialiser tout* : `docker compose down -v`.
