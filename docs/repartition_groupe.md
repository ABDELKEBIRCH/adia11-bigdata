## Repartition equilibree du projet ADIA-11 (4 membres)

Depot : https://github.com/ABDELKEBIRCH/adia11-bigdata

Chaque membre travaille sur **sa branche**, pousse avec **son propre compte GitHub**, puis ouvre une **Pull Request** vers `main`.

| Membre | GitHub | Branche | Role |
|---|---|---|---|
| Abdelkebir | ABDELKEBIRCH | `abdel-core-pipeline` | Ingestion + Coeur Spark/Hudi/ML |
| Wissal | wissalkabous | `membre2-airflow-dashboard` | Airflow + Qualite + Dashboard + MLflow |
| Ismail | ismailoxs | `membre3-tests-ci-notebook` | Tests + Notebook + CI |
| Ayoub | ayouub03 | `membre4-docs-compose` | Docs + Docker Compose + README |

---

### 1) Abdelkebir (`ABDELKEBIRCH`)

Branche : `abdel-core-pipeline`

Fichiers :
- `producer/`, `spark/jobs/01_stream_kafka_to_bronze.py`
- `spark/jobs/common.py`, `02_*`, `03_*`, `04_*`, `06_*`
- `spark/jobs/ml_pipeline.py`, `transforms.py`, `skills_dictionary.py`
- `spark/jobs/tracking.py`, `data_catalog.py`, `spark/submit.sh`

---

### 2) Wissal (`wissalkabous`)

Branche : `membre2-airflow-dashboard`

Fichiers a pusher :
- `airflow/`
- `spark/jobs/05_quality_check.py`
- `dashboard/`
- `mlflow/`

Commandes :
```bash
git clone https://github.com/ABDELKEBIRCH/adia11-bigdata.git
cd adia11-bigdata
git checkout membre2-airflow-dashboard
git add airflow spark/jobs/05_quality_check.py dashboard mlflow
git commit -m "feat(wissal): airflow, qualite, dashboard et mlflow"
git push -u origin membre2-airflow-dashboard
```
PR : https://github.com/ABDELKEBIRCH/adia11-bigdata/pull/new/membre2-airflow-dashboard

---

### 3) Ismail (`ismailoxs`)

Branche : `membre3-tests-ci-notebook`

Fichiers a pusher :
- `tests/`
- `notebooks/`
- `.github/workflows/ci.yml`
- `requirements-dev.txt`
- `.env.example`

Commandes :
```bash
git clone https://github.com/ABDELKEBIRCH/adia11-bigdata.git
cd adia11-bigdata
git checkout membre3-tests-ci-notebook
git add tests notebooks .github/workflows/ci.yml requirements-dev.txt .env.example
git commit -m "feat(ismail): tests, notebook et CI"
git push -u origin membre3-tests-ci-notebook
```
PR : https://github.com/ABDELKEBIRCH/adia11-bigdata/pull/new/membre3-tests-ci-notebook

---

### 4) Ayoub (`ayouub03`)

Branche : `membre4-docs-compose`

Fichiers a pusher :
- `docs/`
- `README.md`
- `docker-compose.yml`
- `PROJECT_COMPLETION_STATUS.md`
- `.gitignore`

Commandes :
```bash
git clone https://github.com/ABDELKEBIRCH/adia11-bigdata.git
cd adia11-bigdata
git checkout membre4-docs-compose
git add docs README.md docker-compose.yml PROJECT_COMPLETION_STATUS.md .gitignore
git commit -m "feat(ayoub): documentation et docker-compose"
git push -u origin membre4-docs-compose
```
PR : https://github.com/ABDELKEBIRCH/adia11-bigdata/pull/new/membre4-docs-compose

---

### Invitation GitHub (a faire par toi, owner)

Sur GitHub : **Settings → Collaborators → Add people**  
Ajouter :
- `wissalkabous`
- `ismailoxs`
- `ayouub03`

Sans invitation acceptee, ils ne pourront pas pusher.

---

### Regles

1. Chacun push avec **son propre compte**.
2. Une branche par membre.
3. Pas de push direct sur `main`.
4. Pull Request obligatoire.
5. Ne pas modifier les fichiers des autres.
