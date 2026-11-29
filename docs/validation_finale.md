# Audit et validation finale — ADIA-11

Ce document dit **ce qui a été vérifié, ajouté, corrigé, et ce qui reste à faire**. Il distingue ce qui a été **exécuté** pendant la finalisation de ce qui n'a été vérifié que **statiquement** ou qui doit être lancé **sur votre machine**.

## 1. Sources utilisées

- Le guide du prof (`Projets_BigData_ADIA_IL_ISSE.xlsx` : « Guide général » + fiche ADIA-11) : architecture imposée, stack autorisée, livrables, barème 60 % groupe / 40 % individuel, soutenance.
- Le projet complet (archive `adia11-bigdata`) : code, Docker, DAG, tests, documentation.
- La photo de la planche du prof (lisible en partie).
- **Non fournis : les supports de cours et les diapositives du prof** (une seule diapositive est partiellement visible sur la photo). Les notions du cours (ACID, BASE, CAP, SCD…) sont donc traitées d'après la planche et les définitions usuelles, pas d'après les supports.

## 2. Audit de départ (vérifié dans le code, pas seulement dans les noms de fichiers)

| Catégorie | Éléments |
|---|---|
| **Correct** | Docker Compose, Kafka (KRaft, topic `offres`), Spark DataFrames / SQL (`RANK`, `LAG`, jointures) / MLlib (Tokenizer, Word2Vec, KMeans), MinIO / S3A, Hudi (Silver et Gold, upsert), Airflow (DAG hebdomadaire), Streamlit, 7 tests pytest |
| **Incomplet** | Gouvernance (qualité et quarantaine seulement) ; modèles et métriques stockés dans MinIO sans suivi d'expériences ; Git (aucun dépôt dans l'archive) |
| **Manquant** | GitHub Actions / CI-CD, notebook Jupyter, MLflow |
| **Incorrect ou incohérent** | Documents : « neuf services » alors que le fichier d'origine en contient 8 et que `minio-init` n'existe pas ; PDF demandés par le guide absents ; rapport avec « Étudiant N » et captures d'écran à insérer |
| **Théorique** | ACID, BASE, CAP, SCD, SQL / NoSQL, gouvernance : expliqués, sans technologie ajoutée |
| **Non interprété** | Mots illisibles de la planche (« Matt. », « ST… », cadres avant les flèches Spark, « 4 kp ») : aucune exigence inventée |

## 3. Ce qui a été fait

**Ajouts**

| Fichier | Rôle |
|---|---|
| `spark/jobs/tracking.py` | suivi MLflow optionnel et non bloquant (paramètres, silhouette par k, artefacts, modèles, un sous-run par k) |
| `mlflow/Dockerfile` | serveur MLflow ; versions épinglées, dont SQLAlchemy (voir §5) |
| `.github/workflows/ci.yml` | CI : pytest, `docker compose config`, compilation, exécution du notebook |
| `requirements-dev.txt`, `.env.example` | dépendances sans Docker ; variables optionnelles (aucun secret) |
| `notebooks/adia11_pipeline_demo.ipynb` | pipeline rejoué en local avec les vrais modules ; livré exécuté |
| `spark/jobs/data_catalog.py` | catalogue de données, lignage, contrôle de schéma |
| `docs/gouvernance_donnees.md`, `docs/concepts_cours.md` | gouvernance (catalogue généré) ; concepts du cours |
| `docs/architecture.png` (nouveau), `docs/architecture_initiale.png` (ancien conservé) | diagramme final |
| `docs/*.pdf`, `docs/resultats_tests_finaux.txt` | PDF du cahier des charges et du rapport ; sortie des 23 tests |
| `tests/test_tracking_mlflow.py`, `tests/test_governance.py`, `tests/test_notebook.py` | 16 nouveaux tests |
| `PROJECT_COMPLETION_STATUS.md` | journal de la finalisation |

**Modifications (les plus petites possibles)**

| Fichier | Modification | Pourquoi |
|---|---|---|
| `docker-compose.yml` | service `mlflow` + volume `mlflow-data` + `MLFLOW_TRACKING_URI` pour `airflow` | serveur de suivi ; aucun service, port, volume ou variable existant n'a changé |
| `airflow/Dockerfile` | `mlflow-skinny==2.16.2` ajouté au `pip install` | le job ML tourne dans cette image : sans client, le suivi serait ignoré |
| `spark/jobs/04_ml_job_clusters.py` | import + un appel `log_clustering_run(...)` après la sauvegarde des modèles | brancher le suivi sans toucher à l'entraînement |
| `spark/jobs/05_quality_check.py` | une règle d'alerte « colonnes Silver conformes au catalogue » | gouvernance : contrôle de schéma |
| `.gitignore` | `.env`, `mlruns/`, `.ipynb_checkpoints/` | éviter de versionner secrets et fichiers générés |
| `README.md`, `docs/rapport_final.md`, `docs/cahier_des_charges.md`, `docs/guide_soutenance.md` (+ .docx) | sections nouvelles, liste de services corrigée, questions de soutenance | refléter le code réel |
| `docs/presentation_soutenance.pptx` | architecture à jour, diapo « Finalisation », « 23/23 tests », étape MLflow dans la démo | idem |

Aucun fichier existant n'a été supprimé ; la logique d'entraînement, de nettoyage et d'agrégation est inchangée.

## 4. Validation

**Exécuté pendant la finalisation (résultats réels)**

| Vérification | Résultat |
|---|---|
| 7 tests d'origine avant toute modification | 7 réussis |
| Suite complète finale (`pytest tests/`) | **23 réussis**, 0 échec (≈ 1 min) ; détail dans `docs/resultats_tests_finaux.txt` |
| Notebook exécuté de bout en bout (plusieurs fois, dont après les dernières modifications) | sans erreur (≈ 50 s), 3 graphiques ; aucun chemin ni bruit système dans les sorties |
| Suivi MLflow de bout en bout | vrai serveur MLflow 2.16.2 avec la même commande que le Compose + stockage S3 **émulé** (moto) : 4 runs (1 parent + 3 enfants), 34 objets dans `datalake/mlflow/`, client sans identifiants S3 |
| Serveur MLflow arrêté | le job continue (test automatique) |
| `docker compose config` | valide ; les 8 services d'origine sont intacts, +`mlflow` = 9 |
| Compilation Python, YAML, `actionlint` sur le workflow | OK |
| `.gitignore` | `.env` et `mlruns/` ignorés (vérifié dans un dépôt temporaire) |
| Résolution des versions épinglées (MLflow, boto3, SQLAlchemy, client dans l'image Airflow) | installées et importées avec Python 3.11 (celui des images) ; client résolu avec les contraintes d'Airflow 2.9.3 |

**Vérifié statiquement seulement (non exécuté ici, pas de démon Docker)**
- le **build** des images (`mlflow/Dockerfile`, `airflow/Dockerfile` modifiée) ;
- le démarrage du service `mlflow` dans Compose et son healthcheck ;
- l'écriture des artefacts dans le **vrai MinIO** (testé contre un S3 émulé) ;
- l'exécution du DAG avec la variable `MLFLOW_TRACKING_URI` ;
- l'exécution du workflow sur GitHub.

**À lancer sur votre machine**
1. `docker compose up -d --build` (les images Airflow et MLflow sont reconstruites) puis `docker compose ps` : 8 services « Up » + `kafka-init` terminé (normal).
2. Dans Airflow, lancer le DAG `adia11_weekly_trends` ; dans la sortie de `ml_job_clusters`, chercher `[mlflow] run … enregistré`.
3. Ouvrir http://localhost:5000 : expérience `adia11-job-clusters`.
4. `git init`, premier `push` (voir README) et vérifier l'onglet **Actions**.
5. `pip install -r requirements-dev.txt && pytest -q tests/` (Java requis), si vous voulez refaire les tests chez vous.

## 5. Problème trouvé et corrigé pendant les tests

MLflow 2.16.2 **ne démarre pas** avec SQLAlchemy ≥ 2.1 (version installée par défaut) : sans correction, le conteneur `mlflow` aurait échoué. SQLAlchemy est épinglé à 2.0.36 dans `mlflow/Dockerfile`. De même, le client MLflow a été ajouté à l'image Airflow : sans lui, le job ML aurait affiché « suivi ignoré » sans rien enregistrer.

## 6. Limites restantes et travail pour l'équipe

- **À remplir par le groupe** : les noms (« Étudiant N », rapport section 8) et les captures d'écran (rapport 5.4) ne peuvent pas être inventés.
- **Git** : l'archive n'est pas un dépôt ; le guide exige un dépôt commun avec un compte par membre. Les contributions individuelles comptent pour la note.
- **Données simulées** : les résultats valident le pipeline, pas le marché réel ; le fichier Kaggle n'a pas été rejoué ici.
- **Pureté du clustering** partiellement circulaire (métier déduit de l'intitulé).
- **Silver relit tout le Bronze** à chaque exécution du DAG (correct grâce à l'upsert, pas incrémental) : non modifié, car le code fonctionne et la consigne était de ne pas réécrire ce qui marche.
- **Identifiants par défaut** (MinIO, Airflow) : cadre pédagogique.
- **PDF du rapport et du cahier** : générés depuis les .docx ; le rapport contient encore les deux zones à compléter ci-dessus.
- **Supports de cours** du prof non fournis : la couverture des notions de la planche repose sur la photo et sur le guide.
