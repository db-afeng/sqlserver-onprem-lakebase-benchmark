-- D5 Zerobus landing tables (one per source table), plus the grants Zerobus needs.
-- Idempotent. ${...} placeholders are filled by archs/d5/lib.sh dbsql_file.
--
-- Shape = what the Debezium Server Zerobus sink writes in payload.mode=typed after
-- ExtractNewRecordState (archs/d5/image/application.properties):
--   * the source row (after image; for deletes the before image), mapped by the sink's
--     type system: DATETIME2 -> epoch micros (TIMESTAMP_NTZ), DECIMAL -> string (DECIMAL)
--   * __deleted   'true'/'false' (delete.tombstone.handling.mode=rewrite)
--   * cdc_*       add.fields=op,source.ts_ms,source.commit_lsn,source.change_lsn,
--                 source.event_serial_no,ts_ms with add.fields.prefix=cdc_
-- Zerobus rejects records with columns the table lacks, so every emitted field has a
-- column. All columns are nullable (Zerobus scenario 1). CDF is on so per-hop timing can
-- read the landing commit time (_commit_timestamp).

CREATE SCHEMA IF NOT EXISTS ${UC_CATALOG}.${UC_SCHEMA}
  COMMENT 'sqllb-bench arch D5: Zerobus landing + SDP AUTO CDC targets (project=sqllb-bench, architecture=d5)';

CREATE TABLE IF NOT EXISTS ${UC_CATALOG}.${UC_SCHEMA}.landing_probe (
  probe_id                   BIGINT,
  run_id                     STRING,
  op_seq                     INT,
  client_sent_utc            TIMESTAMP_NTZ,
  db_commit_utc              TIMESTAMP_NTZ,
  payload                    STRING,
  __deleted                  STRING,
  cdc_op                     STRING  COMMENT 'Debezium op: r (snapshot), c, u, d',
  cdc_source_ts_ms           BIGINT  COMMENT 'SQL Server commit time (cdc.lsn_time_mapping), epoch ms',
  cdc_source_commit_lsn      STRING,
  cdc_source_change_lsn      STRING,
  cdc_source_event_serial_no BIGINT,
  cdc_ts_ms                  BIGINT  COMMENT 'Debezium processing time, epoch ms'
) USING DELTA
COMMENT 'D5 Zerobus landing for bench_cdc.dbo.probe (append-only CDC events)'
TBLPROPERTIES (delta.enableChangeDataFeed = true);

CREATE TABLE IF NOT EXISTS ${UC_CATALOG}.${UC_SCHEMA}.landing_orders (
  order_id                   BIGINT,
  customer_id                INT,
  status                     STRING,
  amount                     DECIMAL(12, 2),
  note                       STRING,
  version                    INT,
  updated_utc                TIMESTAMP_NTZ,
  __deleted                  STRING,
  cdc_op                     STRING  COMMENT 'Debezium op: r (snapshot), c, u, d',
  cdc_source_ts_ms           BIGINT  COMMENT 'SQL Server commit time (cdc.lsn_time_mapping), epoch ms',
  cdc_source_commit_lsn      STRING,
  cdc_source_change_lsn      STRING,
  cdc_source_event_serial_no BIGINT,
  cdc_ts_ms                  BIGINT  COMMENT 'Debezium processing time, epoch ms'
) USING DELTA
COMMENT 'D5 Zerobus landing for bench_cdc.dbo.orders (append-only CDC events)'
TBLPROPERTIES (delta.enableChangeDataFeed = true);

-- Zerobus: USE CATALOG + USE SCHEMA + MODIFY and SELECT directly on each table (ALL PRIVILEGES is not enough).
GRANT USE CATALOG ON CATALOG ${UC_CATALOG} TO `${SP_CLIENT_ID}`;
GRANT USE SCHEMA ON SCHEMA ${UC_CATALOG}.${UC_SCHEMA} TO `${SP_CLIENT_ID}`;
GRANT MODIFY, SELECT ON TABLE ${UC_CATALOG}.${UC_SCHEMA}.landing_probe TO `${SP_CLIENT_ID}`;
GRANT MODIFY, SELECT ON TABLE ${UC_CATALOG}.${UC_SCHEMA}.landing_orders TO `${SP_CLIENT_ID}`;
