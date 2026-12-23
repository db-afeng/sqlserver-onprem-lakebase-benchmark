# syntax=docker/dockerfile:1
# X2 Debezium Server image: upstream 3.8.0.Final plus one static
# application.properties file. No secrets and no runtime downloads.
FROM quay.io/debezium/server:3.8.0.Final@sha256:31f1027eee969d84b69ee057ca7e2aa14afe8ddf4351f3a243278ed36998f426

LABEL org.opencontainers.image.title="sqllb-bench-x2-debezium-server" \
      org.opencontainers.image.description="Debezium Server 3.8.0.Final, SQL Server CDC -> Lakebase JDBC sink (sqllb-bench arch X2)"

COPY --chown=185:0 application.properties /debezium/config/application.properties
