FROM quay.io/jupyter/pyspark-notebook:spark-3.5.3

USER root

# Connectors are baked in so the class does not depend on the network.
ARG MVN=https://repo1.maven.org/maven2
RUN cd /usr/local/spark/jars && \
    for u in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
      io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar ; \
    do wget -q "$MVN/$u" ; done

RUN mkdir -p /data && chown ${NB_UID}:${NB_GID} /data

# The base image ships pyspark.zip but does not put it on the Python path.
ENV PYTHONPATH=/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip

USER ${NB_UID}
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 redis==5.0.8 confluent-kafka==2.5.3
