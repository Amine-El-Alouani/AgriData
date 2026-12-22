FROM apache/airflow:2.10.3-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
RUN mkdir -p /tmp/ivy && chmod -R 777 /tmp/ivy

USER airflow
RUN pip install --no-cache-dir pyspark==3.5.3 great-expectations==0.18.21 mlflow-skinny==2.18.0 "numpy<2"
# Préchauffe le cache Ivy (jars Delta) pour que le premier run du DAG ne dépende pas d'Internet.
RUN python -c "from pyspark.sql import SparkSession; SparkSession.builder.master('local[1]').config('spark.jars.ivy','/tmp/ivy').config('spark.jars.packages','io.delta:delta-spark_2.12:3.2.1').getOrCreate().stop()" || true
