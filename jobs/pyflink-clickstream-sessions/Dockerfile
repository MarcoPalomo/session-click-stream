# PyFlink runtime image for the clickstream sessionization job.
ARG FLINK_VERSION=1.20.1
FROM flink:${FLINK_VERSION}-scala_2.12-java17

ARG FLINK_VERSION=1.20.1
ARG KAFKA_CONNECTOR_VERSION=3.3.0-1.20

USER root

# PyFlink 1.20 supports Python <= 3.11; the jammy base ships 3.10.
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip python3-dev \
 && ln -sf /usr/bin/python3 /usr/bin/python \
 && rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir "apache-flink==${FLINK_VERSION}"

# Kafka connector (fat SQL jar, usable from the DataStream API).
RUN wget -q -O /opt/flink/lib/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar \
    "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar"

# S3 filesystem plugin for checkpoints / savepoints / HA metadata.
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop \
 && cp /opt/flink/opt/flink-s3-fs-hadoop-${FLINK_VERSION}.jar /opt/flink/plugins/s3-fs-hadoop/

COPY --chown=flink:flink src/ /opt/flink/usrlib/
ENV PYTHONPATH=/opt/flink/usrlib

USER flink
