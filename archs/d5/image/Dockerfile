# D5 Debezium Server image: the upstream 3.8.0.Final distribution (it already bundles the
# SQL Server connector, file offset/history storage and the Databricks Zerobus sink with
# zerobus-ingest-sdk 1.3.0) plus the D5 application.properties. No secrets are baked in.
FROM quay.io/debezium/server:3.8.0.Final

LABEL org.opencontainers.image.title="sqllb-bench-d5-debezium-server" \
      org.opencontainers.image.description="Debezium Server 3.8.0.Final, SQL Server CDC -> Databricks Zerobus (sqllb-bench arch D5)"

COPY --chown=185:0 application.properties /debezium/config/application.properties
