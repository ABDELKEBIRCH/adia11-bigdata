"""DAG hebdomadaire ADIA-11 : mise à jour des tendances de compétences.

Le flux Kafka -> Bronze tourne en continu (service spark-streaming). Ce DAG traite ensuite
les données accumulées :

  check_bronze_not_empty -> bronze_to_silver_hudi -> quality_check -> silver_to_gold_hudi
                         -> ml_job_clusters -> hudi_incremental_demo -> pipeline_done

Si le contrôle qualité échoue (règle critique), la suite (Gold, ML) n'est pas exécutée.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

SUBMIT = "bash /opt/adia11/spark/submit.sh /opt/adia11/spark/jobs"


def check_bronze_not_empty() -> None:
    """Échoue si la zone Bronze ne contient encore aucun fichier."""
    from minio import Minio

    endpoint = os.environ["MINIO_ENDPOINT"].replace("http://", "").replace("https://", "")
    client = Minio(endpoint, access_key=os.environ["MINIO_ACCESS_KEY"],
                   secret_key=os.environ["MINIO_SECRET_KEY"], secure=False)
    files = [o for o in client.list_objects(os.environ["BUCKET"], prefix="bronze/offres/", recursive=True)
             if o.object_name.endswith(".parquet")]
    if not files:
        raise RuntimeError("Zone Bronze vide : le streaming Kafka -> Bronze a-t-il démarré ?")
    print(f"{len(files)} fichiers Parquet dans la zone Bronze")


def pipeline_done() -> None:
    print("Pipeline terminé : tables Hudi Silver/Gold à jour, tableau de bord prêt (http://localhost:8501).")


default_args = {"owner": "adia11", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="adia11_weekly_trends",
    description="Silver -> contrôle qualité -> Gold -> MLlib (tendances des compétences)",
    schedule="@weekly",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["adia11", "bigdata", "hudi", "spark"],
) as dag:
    check_bronze = PythonOperator(task_id="check_bronze_not_empty", python_callable=check_bronze_not_empty)

    silver = BashOperator(task_id="bronze_to_silver_hudi", bash_command=f"{SUBMIT}/02_bronze_to_silver_hudi.py ")
    quality = BashOperator(task_id="quality_check", bash_command=f"{SUBMIT}/05_quality_check.py ")
    gold = BashOperator(task_id="silver_to_gold_hudi", bash_command=f"{SUBMIT}/03_silver_to_gold_hudi.py ")
    clusters = BashOperator(task_id="ml_job_clusters", bash_command=f"{SUBMIT}/04_ml_job_clusters.py ")
    incremental = BashOperator(task_id="hudi_incremental_demo", bash_command=f"{SUBMIT}/06_hudi_incremental_demo.py ",
                               retries=0)
    done = PythonOperator(task_id="pipeline_done", python_callable=pipeline_done)

    check_bronze >> silver >> quality >> gold >> clusters >> incremental >> done
