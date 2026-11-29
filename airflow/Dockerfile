FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

# Cache Ivy (jars Hudi / S3A / Kafka téléchargés au premier lancement)
RUN mkdir -p /home/airflow/.ivy2 /opt/adia11 \
    && chown -R airflow /home/airflow/.ivy2 /opt/adia11

USER airflow
# mlflow-skinny : client MLflow léger utilisé par spark/jobs/tracking.py (suivi des expériences, optionnel).
# Version compatible avec les dépendances d'Airflow 2.9.3 (vérifiée avec ses fichiers de contraintes).
RUN pip install --no-cache-dir pyspark==3.5.1 minio==7.2.7 mlflow-skinny==2.16.2
ENV PYTHONUNBUFFERED=1
