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
RUN pip install --no-cache-dir pyspark==3.5.1 minio==7.2.7
ENV PYTHONUNBUFFERED=1
