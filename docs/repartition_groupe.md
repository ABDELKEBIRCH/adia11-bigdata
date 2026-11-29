## Repartition equilibree du projet ADIA-11 (4 membres)

Depot : https://github.com/ABDELKEBIRCH/adia11-bigdata

Chaque membre travaille sur **sa branche**, pousse ses fichiers, puis ouvre une **Pull Request** vers `main`.

---

### Membre 1 — Abdelkebir (deja assigne)

Branche : `abdel-core-pipeline`

**Partie A — Coeur Spark / Lakehouse / ML (partie la plus importante)**
- `spark/jobs/common.py`
- `spark/jobs/02_bronze_to_silver_hudi.py`
- `spark/jobs/03_silver_to_gold_hudi.py`
- `spark/jobs/04_ml_job_clusters.py`
- `spark/jobs/06_hudi_incremental_demo.py`
- `spark/jobs/ml_pipeline.py`
- `spark/jobs/transforms.py`
- `spark/jobs/skills_dictionary.py`
- `spark/jobs/tracking.py`
- `spark/jobs/data_catalog.py`
- `spark/submit.sh`

**Partie B — Ingestion Kafka**
- `producer/`
- `spark/jobs/01_stream_kafka_to_bronze.py`

Taches :
- Kafka -> Bronze (streaming)
- Silver / Gold Hudi (upsert, agrégats)
- Clustering MLlib + suivi MLflow
- Catalogue / lignage

---

### Membre 2 — Orchestration + Qualite + Dashboard

Branche a creer : `membre2-airflow-dashboard`

Fichiers a pusher :
- `airflow/`
- `spark/jobs/05_quality_check.py`
- `dashboard/`
- `mlflow/`

Taches :
- DAG Airflow hebdomadaire (`adia11_weekly_trends`)
- Controles qualite bloquants
- Tableau de bord Streamlit
- Service MLflow (image Docker)

Commandes :
```bash
git clone https://github.com/ABDELKEBIRCH/adia11-bigdata.git
cd adia11-bigdata
git checkout -b membre2-airflow-dashboard
# modifier UNIQUEMENT les fichiers ci-dessus
git add airflow spark/jobs/05_quality_check.py dashboard mlflow
git commit -m "feat(membre2): airflow, qualite, dashboard et mlflow"
git push -u origin membre2-airflow-dashboard
```

---

### Membre 3 — Tests + Notebook + CI

Branche a creer : `membre3-tests-ci-notebook`

Fichiers a pusher :
- `tests/`
- `notebooks/`
- `.github/workflows/ci.yml`
- `requirements-dev.txt`
- `.env.example`

Taches :
- Tests pytest (pipeline, MLflow, gouvernance, notebook)
- Notebook Jupyter de demo locale
- Integration continue GitHub Actions
- Dependances de developpement

Commandes :
```bash
git clone https://github.com/ABDELKEBIRCH/adia11-bigdata.git
cd adia11-bigdata
git checkout -b membre3-tests-ci-notebook
# modifier UNIQUEMENT les fichiers ci-dessus
git add tests notebooks .github/workflows/ci.yml requirements-dev.txt .env.example
git commit -m "feat(membre3): tests, notebook et CI"
git push -u origin membre3-tests-ci-notebook
```

---

### Membre 4 — Documentation + Deploiement Compose

Branche a creer : `membre4-docs-compose`

Fichiers a pusher :
- `docs/`
- `README.md`
- `docker-compose.yml`
- `PROJECT_COMPLETION_STATUS.md`
- `.gitignore`

Taches :
- README clair (lancement + demo)
- Cahier des charges, rapport, guide soutenance, presentation
- Validation finale et architecture
- Docker Compose (plateforme complete)

Commandes :
```bash
git clone https://github.com/ABDELKEBIRCH/adia11-bigdata.git
cd adia11-bigdata
git checkout -b membre4-docs-compose
# modifier UNIQUEMENT les fichiers ci-dessus
git add docs README.md docker-compose.yml PROJECT_COMPLETION_STATUS.md .gitignore
git commit -m "feat(membre4): documentation et docker-compose"
git push -u origin membre4-docs-compose
```

---

### Equilibre des 3 autres membres

| Membre | Volume | Difficulte | Focus |
|---|---|---|---|
| Membre 2 | Moyen | Haute | Airflow + Qualite + Streamlit + MLflow |
| Membre 3 | Moyen | Moyenne | Tests + Notebook + CI |
| Membre 4 | Moyen | Moyenne | Docs + Compose + livrables |

---

### Regles communes

1. Une branche par membre.
2. Ne pas modifier les fichiers des autres.
3. Pas de push direct sur `main`.
4. Ouvrir une Pull Request vers `main`.
5. Apres merge, `git pull origin main` avant de continuer.
