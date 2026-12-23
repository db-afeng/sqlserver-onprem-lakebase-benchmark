# Self-managed Kafka Connect for the benchmark (fallback for MSK Connect, which the
# sandbox role can't use: no kafkaconnect:* permissions). One image for every Connect
# cluster: the capture source (stack capture-msk) and the X1 sink (stack arch-x1).
#
#   Kafka Connect 3.9.2 (apache/kafka, Java 21)  - same 3.9.x line MSK Connect would run
#   Debezium SQL Server source 3.8.0.Final       - plugins/debezium-connector-sqlserver
#   Debezium JDBC sink 3.8.0.Final (+ PG 42.7.15) - plugins/debezium-connector-jdbc
#   aws-msk-iam-auth 2.4.1                        - worker classpath (/opt/kafka/libs)
#
# Build context is staged by build.sh (pinned checksums); nothing is downloaded here
# except curl/jq from the Alpine repos.
# Base pinned by digest (multi-arch index of apache/kafka:3.9.2, 2026-12-23). Image
# kc3.9.2-dbz3.8.0.Final-r1 (sha256:fd133fa5...) was built on exactly these layers.
FROM apache/kafka:3.9.2@sha256:05b4616e0702ef2729327705d54ad6b50ea70b271c4b730fabd2320789fb7b02

USER root
RUN apk add --no-cache curl jq
COPY --chown=appuser:appuser plugins/ /opt/connect-plugins/
COPY --chown=appuser:appuser libs/aws-msk-iam-auth-2.4.1-all.jar /opt/kafka/libs/
COPY --chown=root:root --chmod=0755 entrypoint.sh /usr/local/bin/sqllb-connect
USER appuser

ENV KAFKA_HEAP_OPTS="-Xms1g -Xmx2g" \
    CONNECT_REST_PORT=8083
EXPOSE 8083
ENTRYPOINT ["/usr/local/bin/sqllb-connect"]
