#!/usr/bin/env bash
set -euo pipefail

require_env() {
  local name="$1"
  if [ -z "${!name:-}" ]; then
    echo "missing required environment variable: $name" >&2
    exit 2
  fi
}

for name in \
  SQLSERVER_HOST SQLSERVER_PORT SQLSERVER_DATABASE SQLSERVER_USER SQLSERVER_PASSWORD \
  LAKEBASE_HOST LAKEBASE_DATABASE LAKEBASE_USER LAKEBASE_PASSWORD; do
  require_env "$name"
done

mkdir -p /debezium/state /debezium/config
chmod 0700 /debezium/state

cat >/debezium/config/application.properties <<EOF
debezium.source.connector.class=io.debezium.connector.sqlserver.SqlServerConnector
debezium.source.database.hostname=${SQLSERVER_HOST}
debezium.source.database.port=${SQLSERVER_PORT}
debezium.source.database.user=${SQLSERVER_USER}
debezium.source.database.password=${SQLSERVER_PASSWORD}
debezium.source.database.names=${SQLSERVER_DATABASE}
debezium.source.database.encrypt=true
debezium.source.database.trustServerCertificate=true
debezium.source.topic.prefix=${DEBEZIUM_TOPIC_PREFIX:-x2}
debezium.source.table.include.list=${DEBEZIUM_TABLE_INCLUDE_LIST:-dbo.probe,dbo.orders}
debezium.source.snapshot.mode=${DEBEZIUM_SNAPSHOT_MODE:-initial}
debezium.source.poll.interval.ms=${DEBEZIUM_POLL_INTERVAL_MS:-250}
debezium.source.max.batch.size=${DEBEZIUM_MAX_BATCH_SIZE:-2048}
debezium.source.max.queue.size=${DEBEZIUM_MAX_QUEUE_SIZE:-8192}
debezium.source.streaming.delay.ms=0
debezium.source.heartbeat.interval.ms=1000
debezium.source.tombstones.on.delete=true
debezium.source.decimal.handling.mode=precise
debezium.source.time.precision.mode=adaptive_time_microseconds
debezium.source.offset.storage=org.apache.kafka.connect.storage.FileOffsetBackingStore
debezium.source.offset.storage.file.filename=/debezium/state/offsets.dat
debezium.source.offset.flush.interval.ms=${DEBEZIUM_OFFSET_FLUSH_INTERVAL_MS:-1000}
debezium.source.schema.history.internal=io.debezium.storage.file.history.FileSchemaHistory
debezium.source.schema.history.internal.file.filename=/debezium/state/schema-history.dat

debezium.sink.type=jdbc
debezium.sink.jdbc.connection.url=jdbc:postgresql://${LAKEBASE_HOST}:5432/${LAKEBASE_DATABASE}?sslmode=require
debezium.sink.jdbc.connection.username=${LAKEBASE_USER}
debezium.sink.jdbc.connection.password=${LAKEBASE_PASSWORD}
debezium.sink.jdbc.insert.mode=upsert
debezium.sink.jdbc.primary.key.mode=record_key
debezium.sink.jdbc.delete.enabled=true
debezium.sink.jdbc.schema.evolution=basic
debezium.sink.jdbc.batch.size=${JDBC_BATCH_SIZE:-16}
debezium.sink.jdbc.flush.max.retries=${JDBC_FLUSH_MAX_RETRIES:-12}
debezium.sink.jdbc.flush.retry.delay.ms=${JDBC_FLUSH_RETRY_DELAY_MS:-1000}
debezium.sink.jdbc.use.time.zone=UTC
debezium.sink.jdbc.dialect.postgres.unnest.insert.enabled=false

debezium.format.key.schemas.enable=true
debezium.format.value.schemas.enable=true
EOF
printf '%s%s%s\n' 'debezium.sink.jdbc.collection.name.format=bench.' '$$' '{source.table}' >>/debezium/config/application.properties

exec /debezium/run.sh "$@"
