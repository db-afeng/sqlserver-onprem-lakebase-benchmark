# syntax=docker/dockerfile:1
FROM quay.io/debezium/server:3.8.0.Final

USER root
ADD --chmod=0644 https://jdbc.postgresql.org/download/postgresql-42.7.8.jar /debezium/lib/postgresql-42.7.8.jar
COPY --chmod=0755 entrypoint.sh /opt/x2-entrypoint.sh
RUN mkdir -p /debezium/state /debezium/config && chown -R 1001:1001 /debezium/state /debezium/config
USER 1001

ENTRYPOINT ["/opt/x2-entrypoint.sh"]
