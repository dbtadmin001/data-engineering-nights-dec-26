# PyFlink 2.2 runtime. Python native async I/O is required by Iteration 5.
FROM python:3.11-slim@sha256:db3ff2e1800a8581e2c48a27c3995339d47bdf046da21c7627accd3d51053a93

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/default-java \
    PYTHONPATH=/workspace \
    FLINK_KAFKA_CONNECTOR_JAR=file:///opt/flink-connectors/flink-sql-connector-kafka-5.0.0-2.1.jar

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl default-jdk-headless gettext-base procps \
    && rm -rf /var/lib/apt/lists/*

COPY projects/flight_ops_intelligence/requirements-flink.txt /tmp/requirements-flink.txt
RUN pip install --no-cache-dir -r /tmp/requirements-flink.txt

RUN mkdir -p /opt/flink-connectors /var/lib/flink/checkpoints \
    && curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.1/flink-sql-connector-kafka-5.0.0-2.1.jar \
      --output /opt/flink-connectors/flink-sql-connector-kafka-5.0.0-2.1.jar \
    && curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-flink-runtime-2.1/1.11.0/iceberg-flink-runtime-2.1-1.11.0.jar \
      --output /opt/flink-connectors/iceberg-flink-runtime-2.1-1.11.0.jar \
    && curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.11.0/iceberg-aws-bundle-1.11.0.jar \
      --output /opt/flink-connectors/iceberg-aws-bundle-1.11.0.jar \
    && curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-api/3.4.1/hadoop-client-api-3.4.1.jar \
      --output /opt/flink-connectors/hadoop-client-api-3.4.1.jar \
    && curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.4.1/hadoop-client-runtime-3.4.1.jar \
      --output /opt/flink-connectors/hadoop-client-runtime-3.4.1.jar \
    && curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-gateway/2.1.1/flink-sql-gateway-2.1.1.jar \
      --output /opt/flink-connectors/flink-sql-gateway-2.1.1.jar \
    && chmod -R 0755 /var/lib/flink

WORKDIR /workspace
COPY projects/flight_ops_intelligence/modules /workspace/projects/flight_ops_intelligence/modules
COPY projects/flight_ops_intelligence/flink /workspace/projects/flight_ops_intelligence/flink
COPY projects/flight_ops_intelligence/airports /workspace/projects/flight_ops_intelligence/airports
COPY projects/flight_ops_intelligence/lakehouse/sql /workspace/projects/flight_ops_intelligence/lakehouse/sql
COPY platforms/onprem/docker/flight-flink/cluster-entrypoint.sh /usr/local/bin/flight-flink-entrypoint

RUN useradd --create-home --uid 10001 flink \
    && cp /opt/flink-connectors/*.jar /usr/local/lib/python3.11/site-packages/pyflink/lib/ \
    && cp /usr/local/lib/python3.11/site-packages/pyflink/opt/flink-python-2.1.1.jar /usr/local/lib/python3.11/site-packages/pyflink/lib/ \
    && cp /usr/local/lib/python3.11/site-packages/pyflink/opt/flink-sql-client-2.1.1.jar /usr/local/lib/python3.11/site-packages/pyflink/lib/ \
    && chmod 0755 /usr/local/bin/flight-flink-entrypoint \
    && chown -R flink:flink /workspace /var/lib/flink \
      /usr/local/lib/python3.11/site-packages/pyflink/log \
      /usr/local/lib/python3.11/site-packages/pyflink/conf
USER flink

ENTRYPOINT ["/usr/local/bin/flight-flink-entrypoint"]
CMD ["submit"]
