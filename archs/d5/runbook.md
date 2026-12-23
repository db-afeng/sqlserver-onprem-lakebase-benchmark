# D5 runbook: Debezium Server → Zerobus → Delta → SDP AUTO CDC → Continuous synced table → Lakebase

```
SQL Server bench_cdc (CDC, Mac) ◀─pull (Mesh route 172.28.0.0/24)── Debezium Server 3.8.0.Final (ECS Fargate, sqllb-bench-d5)
   ──gRPC (NAT)──▶ Zerobus ──▶ Delta landing_probe / landing_orders (append-only change events, CDF on)
   ──▶ SDP pipeline sqllb-bench-d5-auto-cdc (serverless, continuous): AUTO CDC SCD1 ──▶ Delta probe / orders (CDF on)
   ──▶ Continuous synced tables sqllb_d5_lakebase.bench.{probe,orders} (one shared pipeline) ──▶ Lakebase sqllb-d5 bench.{probe,orders}
```

## What runs where

| Piece | Where | Name / id |
|---|---|---|
| Debezium Server 3.8.0.Final, Databricks Zerobus sink (`payload.mode=typed`, gRPC) | AWS ECS Fargate, private subnets of the benchmark VPC, 1 vCPU / 2 GB x86_64 | cluster `sqllb-bench-d5`, service `sqllb-bench-d5-debezium`, image pinned **by digest** `…/sqllb-bench-d5-debezium-server@sha256:15149dc2…` (ECR; tag `3.8.0.Final-d5`). The service has `propagate_tags=SERVICE` and `enable_ecs_managed_tags=true`, so tasks carry `architecture=d5` for cost attribution |
| Offsets + schema history | EFS `sqllb-bench-d5-debezium-state` (access point `/debezium-d5`, uid 185) mounted at `/debezium/data` | `offsets.dat`, `schema-history.dat` |
| Secrets | Secrets Manager → ECS task env | `sqllb-bench/sqlserver/bench-reader` (username, password), `sqllb-bench/databricks/sp` (client_id, client_secret) |
| Logs | CloudWatch | `/sqllb-bench/d5/debezium-server` |
| Service principal | Databricks workspace | `sqllb-bench-sp` (shared, created by `scripts/databricks/ensure-sp.sh`), USE CATALOG/SCHEMA + MODIFY/SELECT on the two landing tables |
| Zerobus landing | UC `lakebase_sqlserver_catalog.sqllb_d5.landing_probe`, `.landing_orders` | endpoint `7474653045314606.zerobus.us-west-2.cloud.databricks.com` |
| SDP pipeline (serverless, continuous, tags project/architecture) | Databricks | `sqllb-bench-d5-auto-cdc` (`0ebcb411-addf-41e3-85b2-46cc3954b380`), source `archs/d5/pipeline/d5_auto_cdc.sql` uploaded to `/Workspace/Shared/sqllb-bench/d5/pipeline/` |
| AUTO CDC targets (streaming tables, CDF on) | UC | `lakebase_sqlserver_catalog.sqllb_d5.probe`, `.orders` |
| Lakebase project (2–16 CU, scale-to-zero, 300 s suspend, PG 17) | Databricks | `sqllb-d5`, endpoint `projects/sqllb-d5/branches/production/endpoints/primary` |
| UC catalog on the Lakebase database | UC | `sqllb_d5_lakebase` (→ `databricks_postgres`) |
| Continuous synced tables (one bin-packed pipeline) | UC + Lakebase | `sqllb_d5_lakebase.bench.probe`, `sqllb_d5_lakebase.bench.orders`; pipeline `771f9d92-b8ef-4703-abb7-261c8dfc23ac`; storage `lakebase_sqlserver_catalog.sqllb_d5` |
| **Lakebase target tables** | Postgres `databricks_postgres` | **`bench.probe`, `bench.orders`** (PKs `probe_id`, `order_id`) |
| Harness login | Postgres native role | `bench_probe` (SELECT on `bench`), password in `sqllb-bench/lakebase/d5` (`probe_password`) and `.env` (`LAKEBASE_D5_PROBE_PASSWORD`) |

### Record mapping (what the Zerobus sink writes)
`ExtractNewRecordState` flattens each change: the after image (the before image for deletes, `delete.tombstone.handling.mode=rewrite`), `__deleted`, and `add.fields=op,source.ts_ms,source.commit_lsn,source.change_lsn,source.event_serial_no,ts_ms` with prefix `cdc_`. `RegexRouter` maps topic `sqllb_d5.bench_cdc.dbo.<t>` to `lakebase_sqlserver_catalog.sqllb_d5.landing_<t>`. In `typed` mode the sink's type system sends DATETIME2 as epoch microseconds (→ `TIMESTAMP_NTZ`) and DECIMAL as a string (→ `DECIMAL(12,2)`). Zerobus rejects unknown columns, so the landing DDL (`archs/d5/databricks/00-landing.sql`) has a column for every emitted field.

### Apply semantics
`AUTO CDC … KEYS (pk) APPLY AS DELETE WHEN cdc_op = 'd' SEQUENCE BY named_struct(commit_lsn, change_lsn, event_serial_no) STORED AS SCD TYPE 1`. SQL Server LSNs are fixed-width hex strings, so string order is log order. Duplicates (Zerobus and Debezium are at-least-once) carry the same sequence and are idempotent; an older replayed event, including a replayed delete, loses to the newer one. The synced tables then upsert or delete in Postgres from the targets' change data feed.

### Postgres types
These come from the synced-table type mapping, not the docs/02 §3 DDL: `text` for VARCHAR/NVARCHAR, `numeric` (no typmod) for DECIMAL(12,2), `timestamp without time zone` (µs; the 7th fractional digit is truncated) for DATETIME2(7), and `bigint`/`integer` unchanged. The synced-table pipeline owns the DDL. It creates and alters the tables as the creating user's role (`alex.feng@databricks.com`), which owns them. That satisfies docs/02 §9's rule that the apply engine's role owns the targets, so additive schema changes can ALTER them. The tables are read-only in Postgres (SELECT, CREATE INDEX and DROP only).

## Start / stop / status

```sh
archs/d5/control.sh status         # one JSON line; exit 0 running, 3 stopped, 1 partial. Never wakes Lakebase
archs/d5/control.sh start          # both pipelines RUNNING + Debezium streaming; no-op if already running
archs/d5/control.sh stop           # ECS running = pending = 0, both pipelines IDLE; no-op if already stopped
archs/d5/control.sh outage-start   # stop only the Databricks apply side; Debezium keeps landing into Zerobus
archs/d5/control.sh outage-end
archs/d5/control.sh capture-stop | capture-start
archs/d5/control.sh schema-change  # ALTER TABLE landing_orders ADD COLUMNS (loyalty_tier STRING)
archs/d5/control.sh redeploy       # force a new ECS deployment, wait for the NEW task to stream
```
The copy in `<state>/archs/D5/` is self-contained and needs only `aws`, `databricks` and `jq`.

**Time budget.** Each verb has one deadline, and every CLI call inside it is bounded by the time left (at most 60 s per call, idempotent reads retried up to 3 times), so `control.sh` returns before the harness gives up on it:

| Verbs | Budget | Override |
|---|---|---|
| `stop`, `outage-start`, `capture-stop` | 870 s, hard cap (the harness's stop-others may use another arch's `stop_timeout_s`, often 900) | `D5_STOP_BUDGET_S` (lower only) |
| `start`, `outage-end`, `capture-start`, `redeploy` | 840 s (harness.yaml `start_timeout_s: 900`) | `D5_START_BUDGET_S` |
| `status` / `schema-change` | 60 s / 120 s | |

The pipelines are stopped with `pipelines stop --no-wait` and started with `start-update` (which returns at once), then polled here: no CLI default wait (20 min) is involved. `start` kicks both pipelines and ECS first, then waits for all three, so the waits overlap. Already RUNNING / IDLE / desired 0 / streaming are short-circuited, and a pipeline that is STOPPING is waited to IDLE before `start-update`.

**Failure behaviour.** `start` fails fast, with the update id and the update's first ERROR event, when a pipeline update ends FAILED/CANCELED/COMPLETED and no newer update shows up within 20 s (a visible retry is followed instead). It also fails on an ECS `rolloutState=FAILED` or after two Debezium task crashes (`TaskFailedToStart` / `EssentialContainerExited`, with the stopped reason). `stop` succeeds as soon as `runningCount = pendingCount = 0`, whatever the deployments' `rolloutState`. Transient `describe-services` errors are retried (up to 6 in a row). A missing pipeline (empty id) makes `stop` log and skip it (exit 0) and makes `start` die with a pointer to `setup-databricks.sh`.

**Lakebase stays asleep when D5 is stopped.** `databricks postgres get-synced-table` connects to the Lakebase compute: one call took a suspended endpoint from IDLE to ACTIVE in 3 s (verified 2026-12-23). The old `control.sh` called it in `status`, `start` and `stop` to find the sync pipeline, so every status poll restarted the 300 s suspend timer. `control.sh` now finds the pipeline by name (`Synced table: sqllb_d5_lakebase.bench.probe …`) and reads the endpoint with `postgres get-endpoint`, which is control-plane only. `setup-databricks.sh synced|verify` (and the synced-table page in the UI) still call `get-synced-table`, which is fine for setup.

**Resume without data loss.** Debezium resumes from the LSN in `offsets.dat` on EFS. The SQL Server CDC tables keep changes for 3 days (default cleanup retention), so a stop of up to about 3 days loses nothing. The SDP pipeline resumes from its streaming checkpoints over the landing tables, which keep every event. The synced tables resume from the targets' CDF version. Never run `start-update --full-refresh` on either pipeline. On the SDP pipeline it would rebuild the targets from the landing tables, which is safe but slow. On the sync pipeline it would re-snapshot.

## Setup from scratch

```sh
export TF_VAR_owner=alex.feng@databricks.com
scripts/databricks/ensure-sp.sh                    # shared SP + OAuth secret (idempotent)
archs/d5/setup-databricks.sh landing               # schema, landing tables, grants
archs/d5/setup-databricks.sh pipeline              # SDP pipeline (starts running: continuous)
archs/d5/setup-databricks.sh lakebase              # project sqllb-d5, endpoint 2-16 CU / 300 s, read back
archs/d5/setup-databricks.sh catalog               # UC catalog sqllb_d5_lakebase
archs/d5/setup-databricks.sh synced                # Continuous synced tables (needs the targets to exist)
archs/d5/setup-databricks.sh role                  # bench_probe login (after the synced tables exist)
(cd infra/stacks/arch-d5 && terraform init && terraform apply)   # ECR, EFS, IAM, ECS cluster/service (desired 0)
archs/d5/build-push.sh                             # image -> ECR; prints the digest. Pin it: terraform apply -var image_digest=<digest>
archs/d5/control.sh start
archs/d5/smoke.sh source --n 5                     # I/U/D smoke with per-hop timing
archs/d5/control.sh stop
```
`archs/d5/setup-databricks.sh verify` prints a JSON summary and writes `<state>/outputs/arch-d5-databricks.json`. Terraform outputs are in `<state>/outputs/arch-d5.json`.

## Destroy

```sh
archs/d5/control.sh stop
(cd infra/stacks/arch-d5 && terraform destroy)     # ECS, EFS (offsets!), ECR, IAM, logs
databricks postgres delete-synced-table synced_tables/sqllb_d5_lakebase.bench.probe  --profile sqlserver-lakebase
databricks postgres delete-synced-table synced_tables/sqllb_d5_lakebase.bench.orders --profile sqlserver-lakebase
databricks postgres delete-catalog catalogs/sqllb_d5_lakebase --profile sqlserver-lakebase
databricks pipelines delete 0ebcb411-addf-41e3-85b2-46cc3954b380 --profile sqlserver-lakebase
databricks postgres delete-project projects/sqllb-d5 --purge --profile sqlserver-lakebase
# then DROP SCHEMA lakebase_sqlserver_catalog.sqllb_d5 CASCADE and the secret sqllb-bench/lakebase/d5.
# Keep sqllb-bench-sp and sqllb-bench/databricks/sp: they are shared.
```

## Smoke tools

- `archs/d5/smoke.sh source --n 5`: 5 INSERT, 5 UPDATE and 5 DELETE on each of `dbo.probe` and `dbo.orders` (10 rows, 30 row-ops) as `bench_writer`. It waits for each change in Lakebase and reports per-hop timing (commit → `source.ts_ms` → Debezium `ts_ms` → landing commit → target commit → Lakebase visible). Results go to `<state>/results/D5/smoke/`, with `"kind": "smoke"` and the capture agent and pollinginterval in effect (read as `bench_reader`). The committed copies are in `results/D5/smoke/`.
- `archs/d5/smoke.sh synthetic --n 3`: the same, with events written straight to Zerobus (no SQL Server). It uses negative keys and deletes them again.
- `archs/d5/smoke.sh reconcile`: compares full row sets between SQL Server and Lakebase (positive keys only).
- `archs/d5/tools/zerobus_synthetic.py {insert|update|delete}`: minimal Zerobus SDK check (auth, grants, record shape).
- `archs/d5/tools/replay_test.py ORDER_ID:c ...`: at-least-once check. It re-sends stored landing events through Zerobus with the same LSNs and asserts Lakebase is unchanged.

## Profile 7 (schema change): how D5 handles `orders.loyalty_tier`
The harness owns the source side and the restore (docs/02 §9): `ALTER TABLE dbo.orders ADD loyalty_tier VARCHAR(16) NULL`, then capture instance `dbo_orders_v2`, then writes. Hop by hop:
1. **Debezium Server.** The SQL Server connector sees the newer capture instance and switches from `dbo_orders` to `dbo_orders_v2` at its start LSN. It records the DDL in the schema history on EFS and emits `loyalty_tier` in the flattened row. No restart is needed.
2. **Zerobus.** It never evolves a table and rejects unknown columns. The harness calls `schema_change_hook` (`control.sh schema-change`) after the ALTER, which runs `ALTER TABLE landing_orders ADD COLUMNS IF NOT EXISTS (loyalty_tier STRING)`. That has to happen before rows using the column are captured. If it hasn't, the sink's batch fails, Debezium Server stops without committing the offset, ECS restarts the task, and it retries from the last offset. Nothing is lost; the pipeline stalls until the column exists.
3. **SDP AUTO CDC.** `orders_changes` selects `* EXCEPT (<cdc metadata>)`. When the landing schema grows, the streaming read fails once with a schema-change error, the continuous pipeline restarts the flow, and AUTO CDC adds `loyalty_tier` to `sqllb_d5.orders`. Earlier rows hold NULL.
4. **Continuous synced table.** Additive source columns are supported in Triggered and Continuous modes, so the column is added to Postgres `bench.orders`. This is documented but not yet exercised on D5: profile 7 is its first run, so record what actually happens, including whether the sync pipeline restarts.
5. **Revert.** The harness drops the column at the source and disables `dbo_orders_v2`. D5 then stops populating the column, which stays (nullable) in landing, the target and Postgres. Reconcile against the contract columns only.

## Known quirks

- **Timestamps and TIMESTAMP_NTZ.** SDP streaming tables need `'delta.feature.timestampNtz' = 'supported'` in TBLPROPERTIES. Without it the first update fails with `DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT`.
- **A streaming table works as a synced-table source.** The docs list only Delta/Iceberg tables, views and MVs, but `create-synced-table` accepted the AUTO CDC streaming tables and syncs Continuously. No MV hop is needed.
- **CDF works on the Zerobus landing tables** (verified with `table_changes`), contrary to the design doc's note.
- **Zerobus never evolves the landing table.** Run `control.sh schema-change` before a new source column reaches Debezium. Otherwise the sink's batch fails and Debezium retries without committing offsets, so nothing is lost and the pipeline stalls until the column exists.
- **Lakebase suspension.** The synced-table pipeline keeps up to 16 connections per table open while it runs, so the endpoint likely never scales to zero with the pipeline up. After `control.sh stop` (or `outage-start`) with no other clients, it suspends about 5 min after the last connection. Anything that connects restarts that timer: `get-synced-table`, the synced-table UI page, `psql`, the harness probe and reconcile. `status.last_active_time` is not updated by such wake-ups, so read `current_state`. When it was awake, `pg_stat_activity` showed only Lakebase's own `cloud_admin` sessions (`compute_ctl` monitors, `vm-monitor`): no leftover client session.
- **Synthetic rows.** The pre-SQL-Server validation used negative keys (−1, −2, −1001…). All were deleted again through the same CDC path. The landing tables still hold those events, and the AUTO CDC targets hold no rows for them.
- **Stopped synced tables report `SYNCED_TABLE_ONLINE_PIPELINE_FAILED`.** That is what `pipelines stop` on the synced-table pipeline produces. The Postgres tables stay online and readable, and `control.sh start` (`start-update`) returns them to `ONLINE_CONTINUOUS_UPDATE`. `control.sh status` judges by pipeline state, not this flag.
- **The shared SQL Server capture can change under you.** From 04:06Z on 2026-12-23, X3's DMS publication replaced `cdc.bench_cdc_capture` with the replication Log Reader Agent (fixed 5 s). Debezium keeps working because the same change tables are filled, but latencies measured then are labelled as such in `results/D5/smoke/20261223/notes.md`. If Debezium errors around a capture-job change, run `control.sh capture-stop && control.sh capture-start`. Offsets resume from EFS.
- **Start and stop times** (live, 2026-12-23T08:33Z, `results/D5/smoke/20261223/control-proof.log`). `start` from fully stopped took 132 s: both pipelines were RUNNING after ~30 s, and ECS plus Debezium took ~2 min to reach "Starting streaming", in parallel. `start` when already running is a 15 s no-op, `stop` takes 17 s, and `stop` when already stopped is a 7 s no-op. `outage-end` (Databricks side only) should take ~35 s, the pipeline part of `start`; it was not timed separately.
- **Updating the SDP pipeline starts it.** `setup-databricks.sh pipeline` on a stopped continuous pipeline starts an update. Run `control.sh stop` afterwards if D5 should stay stopped.
