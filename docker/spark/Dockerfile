# Cluster image: Python 3.10 on driver and executors, Spark 3.5.0, Kafka connector baked in.
# Spark + JDK are copied from the official image (which ships Python 3.8, so it is not used
# directly). No apt-get: the Debian mirrors are unreliable from this Docker host.
FROM apache/spark:3.5.0 AS spark

FROM python:3.10-slim
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3
ENV PATH=$JAVA_HOME/bin:$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH \
    PYTHONPATH=/opt/spark-app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

# Kafka source for Structured Streaming + runtime deps (no ivy download at job start).
COPY docker/spark/fetch_jars.py /tmp/fetch_jars.py
RUN python /tmp/fetch_jars.py /opt/spark/jars && rm /tmp/fetch_jars.py

# Executor/driver runtime deps only (+ pytest for the in-cluster tests). PySpark itself comes from $SPARK_HOME/python
# (the same 3.5.0 build as the JVM), not from pip.
RUN pip install --no-cache-dir --retries 10 --timeout 60 \
        pyyaml==6.0.1 kafka-python==2.2.15 "requests>=2.31" pytest==8.0.2

COPY docker/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
WORKDIR /opt/spark-app
EXPOSE 4040 7077 8080 8081
CMD ["bash"]
