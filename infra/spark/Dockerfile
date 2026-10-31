# Spark runtime for batch jobs, MLlib training and Structured Streaming (master, worker, drivers).
FROM apache/spark:3.5.9-scala2.12-java17-python3-ubuntu

USER root

# Kafka source for Structured Streaming + PostgreSQL JDBC, pinned and SHA-1 verified from Maven Central
# (versions from spark-parent_2.12:3.5.9 pom: kafka 3.4.1, commons-pool2 2.11.1).
RUN set -eux; cd /opt/spark/jars; M=https://repo1.maven.org/maven2; \
    for p in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.9/spark-sql-kafka-0-10_2.12-3.5.9.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.9/spark-token-provider-kafka-0-10_2.12-3.5.9.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/postgresql/postgresql/42.7.14/postgresql-42.7.14.jar ; do \
        f="$(basename $p)"; \
        curl -fsSL --retry 3 -o "$f" "$M/$p"; \
        curl -fsSL --retry 3 -o "$f.sha1" "$M/$p.sha1"; \
        echo "$(cut -c1-40 "$f.sha1")  $f" | sha1sum -c -; rm "$f.sha1"; \
    done

COPY requirements-spark.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir -r /tmp/requirements-spark.txt && pip freeze > /opt/spark/PIP_FREEZE.txt

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY log4j2.properties /opt/spark/conf/log4j2.properties

ENV HADOOP_USER_NAME=citibike \
    PYTHONPATH=/opt/project/src \
    PYSPARK_PYTHON=python3 \
    TZ=UTC

USER spark
WORKDIR /opt/project
