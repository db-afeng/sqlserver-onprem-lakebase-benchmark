-- Architecture D5, Lakeflow Spark Declarative Pipeline (serverless, continuous).
--
-- Zerobus landing tables (append-only Debezium change events, one row per event) ->
-- AUTO CDC (SCD type 1) streaming tables lakebase_sqlserver_catalog.sqllb_d5.{probe,orders},
-- which the Continuous synced tables replicate into Lakebase.
--
-- Ordering and idempotency: Zerobus is at-least-once and Debezium can replay after a
-- restart, so duplicates are expected. SEQUENCE BY uses the source log position
-- (commit LSN, change LSN, event serial number). Debezium renders SQL Server LSNs as
-- fixed-width hex ("0000002b:00000c58:0003"), so string order is log order. A duplicate
-- carries the same sequence value as the original, and an older event replayed after a
-- newer one (including a replayed delete) loses to the newer one. Snapshot rows (op 'r')
-- have no change LSN; their commit LSN is the snapshot position, which is below every
-- streamed change, and coalesce() keeps the struct free of NULLs.
--
-- Schema evolution (profile 7): the views select * EXCEPT the CDC metadata, so a column added
-- to a landing table (control.sh schema-change, e.g. orders.loyalty_tier) reaches the AUTO CDC
-- target. The landing stream then fails once with a schema-change error, the continuous
-- pipeline restarts the flow, and the target gains the column (earlier rows: NULL).

CREATE TEMPORARY VIEW probe_changes AS
SELECT
  * EXCEPT (__deleted, cdc_source_ts_ms, cdc_source_commit_lsn, cdc_source_change_lsn, cdc_source_event_serial_no, cdc_ts_ms),
  named_struct(
    'commit_lsn', coalesce(cdc_source_commit_lsn, ''),
    'change_lsn', coalesce(cdc_source_change_lsn, ''),
    'event_serial_no', coalesce(cdc_source_event_serial_no, 0L)) AS cdc_seq
FROM STREAM(lakebase_sqlserver_catalog.sqllb_d5.landing_probe);

CREATE OR REFRESH STREAMING TABLE probe
COMMENT 'D5 target for bench_cdc.dbo.probe (AUTO CDC SCD1 from landing_probe); source of the Lakebase synced table'
TBLPROPERTIES (delta.enableChangeDataFeed = true, 'delta.feature.timestampNtz' = 'supported');

CREATE FLOW probe_cdc AS AUTO CDC INTO probe
FROM STREAM(probe_changes)
KEYS (probe_id)
APPLY AS DELETE WHEN cdc_op = 'd'
SEQUENCE BY cdc_seq
COLUMNS * EXCEPT (cdc_op, cdc_seq)
STORED AS SCD TYPE 1;

CREATE TEMPORARY VIEW orders_changes AS
SELECT
  * EXCEPT (__deleted, cdc_source_ts_ms, cdc_source_commit_lsn, cdc_source_change_lsn, cdc_source_event_serial_no, cdc_ts_ms),
  named_struct(
    'commit_lsn', coalesce(cdc_source_commit_lsn, ''),
    'change_lsn', coalesce(cdc_source_change_lsn, ''),
    'event_serial_no', coalesce(cdc_source_event_serial_no, 0L)) AS cdc_seq
FROM STREAM(lakebase_sqlserver_catalog.sqllb_d5.landing_orders);

CREATE OR REFRESH STREAMING TABLE orders
COMMENT 'D5 target for bench_cdc.dbo.orders (AUTO CDC SCD1 from landing_orders); source of the Lakebase synced table'
TBLPROPERTIES (delta.enableChangeDataFeed = true, 'delta.feature.timestampNtz' = 'supported');

CREATE FLOW orders_cdc AS AUTO CDC INTO orders
FROM STREAM(orders_changes)
KEYS (order_id)
APPLY AS DELETE WHEN cdc_op = 'd'
SEQUENCE BY cdc_seq
COLUMNS * EXCEPT (cdc_op, cdc_seq)
STORED AS SCD TYPE 1;
