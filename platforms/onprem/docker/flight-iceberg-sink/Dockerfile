# Dedicated Flink 2.0 sink runtime: exact engine alignment for Iceberg and Kafka artifacts.
FROM flink:2.0.1-scala_2.12-java17

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends gettext-base curl \
    && rm -rf /var/lib/apt/lists/* \
    && curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-flink-runtime-2.0/1.11.0/iceberg-flink-runtime-2.0-1.11.0.jar \
      --output /opt/flink/lib/iceberg-flink-runtime-2.0-1.11.0.jar \
    && curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.11.0/iceberg-aws-bundle-1.11.0.jar \
      --output /opt/flink/lib/iceberg-aws-bundle-1.11.0.jar \
    && curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/4.0.1-2.0/flink-sql-connector-kafka-4.0.1-2.0.jar \
      --output /opt/flink/lib/flink-sql-connector-kafka-4.0.1-2.0.jar \
    && curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-api/3.4.1/hadoop-client-api-3.4.1.jar \
      --output /opt/flink/lib/hadoop-client-api-3.4.1.jar \
    && curl --fail --location --retry 3 \
      https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.4.1/hadoop-client-runtime-3.4.1.jar \
      --output /opt/flink/lib/hadoop-client-runtime-3.4.1.jar

COPY projects/flight_ops_intelligence/lakehouse/sql /opt/flink/sql
COPY platforms/onprem/docker/flight-iceberg-sink/run.sh /opt/flink/run-flight-sink.sh
RUN chmod 0755 /opt/flink/run-flight-sink.sh
USER flink
ENTRYPOINT ["/opt/flink/run-flight-sink.sh"]
