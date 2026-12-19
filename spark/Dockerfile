FROM apache/spark:3.5.3

USER root
RUN python3 -m pip install --no-cache-dir --upgrade "pip<25.1" && python3 -m pip install --no-cache-dir great-expectations==0.18.21 "numpy<2" mlflow-skinny==2.18.0 "notebook<7.3" "jupyterlab<4.3" && mkdir -p /tmp/ivy && chmod -R 777 /tmp/ivy

USER spark
RUN echo ':quit' | /opt/spark/bin/spark-shell --conf spark.jars.ivy=/tmp/ivy --packages io.delta:delta-spark_2.12:3.2.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 || true