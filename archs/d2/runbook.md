# Arch D2 runbook: LFC integrated CDC (Continuous) → Delta → Continuous synced table → Lakebase

```
SQL Server bench_ct (Change Tracking, Mac/Docker 172.28.0.10)
   ▲ pull: TDS/TLS as lfc_ingest
   │ NCC sqllb-bench-ncc private endpoint ─▶ VPC endpoint service ─▶ internal NLB :1433 ─▶ Mesh node ─▶ Cloudflare ─▶ tunnel
LFC integrated CDC pipeline sqllb-bench-d2-lfc   (serverless, continuous, channel PREVIEW, SCD1)
   ▼ extract → staging volume (sqllb_d2_staging) → apply (MERGE)
Delta streaming tables lakebase_sqlserver_catalog.sqllb_d2.{orders,probe}   (CDF + row tracking on, set by LFC)
   ▼ synced-table pipeline (Continuous, one pipeline for both tables)
Lakebase sqllb-d2 / databricks_postgres: bench.orders, bench.probe
```

## What runs where

| Piece | Where | Name / id |
|---|---|---|
| Source | Mac Docker, `sqllb-sqlserver`, DB `bench_ct` | login `lfc_ingest`; Lakeflow utility objects v1.7 in `bench_ct.dbo` |
| Network | Account NCC + PrivateLink | NCC `sqllb-bench-ncc` (`c36aaf0e-…`), rule `f836ea66-…` → `vpce-01d045133c3f5251a`, domain `sqlserver.onprem.sqllb-bench.internal`, attached to workspace 7474653045314606 |
| UC connection | metastore | `sqllb_bench_d2_sqlserver` (TYPE sqlserver, host = NCC domain, password `secret('sqllb-bench','d2-lfc-ingest-password')`, trustServerCertificate) |
| Capture + apply to Delta | Databricks serverless | pipeline `sqllb-bench-d2-lfc` (`0ac910ba-3d8b-418d-9bec-daa500f23618`), tags project/architecture |
| Delta | UC | `lakebase_sqlserver_catalog.sqllb_d2.{probe,orders}` (streaming tables), staging volume in `sqllb_d2_staging` |
| Apply to Lakebase | Databricks serverless (managed by synced tables) | pipeline `88b915ee-b75f-4df4-9ab3-51ee5c13e634`, synced tables `sqllb_d2_lakebase.bench.{probe,orders}` |
| Target | Lakebase project `sqllb-d2`, endpoint `primary` (2–16 CU, 300 s suspend) | `ep-sweet-bread-d1wknjw1.database.us-west-2.cloud.databricks.com` / `databricks_postgres` / `bench.probe`, `bench.orders` |
| Harness read role | Lakebase native role | `sqllb_d2_reader` (SELECT on `bench.*`), secret `sqllb-bench/lakebase/d2`, `.env` `LAKEBASE_D2_READER_PASSWORD` |

IDs are cached in `<state>/archs/D2/ids.json`; runtime outputs in `<state>/outputs/arch-d2-runtime.json`,
Terraform outputs in `<state>/outputs/arch-d2.json`.

## Build (idempotent, in order)

```sh
# 1. network + UC schemas (Terraform, S3 backend key arch-d2/terraform.tfstate)
cd infra/stacks/arch-d2 && terraform init && env -u DATABRICKS_WORKSPACE_ID TF_VAR_owner=alex.feng@databricks.com terraform apply
terraform output -json > <state>/outputs/arch-d2.json
# 2. everything else
archs/d2/setup.sh sqlserver     # lfc_ingest + grants, utility_script.sql v1.7 (downloaded, sha256-pinned), CT setup, verify
archs/d2/setup.sh secrets       # Databricks scope sqllb-bench + Secrets Manager sqllb-bench/sqlserver/lfc-ingest
archs/d2/setup.sh connection    # CREATE CONNECTION IF NOT EXISTS ... (SQL on the Serverless Starter Warehouse)
archs/d2/setup.sh lakebase      # project sqllb-d2, endpoint 2-16 CU / 300 s, read back + check, UC catalog sqllb_d2_lakebase
archs/d2/nettest.sh             # serverless job: DNS + TCP + TDS PRELOGIN + TLS through the NCC (needs rtt_ms go-signal)
archs/d2/setup.sh pipeline      # LFC pipeline (refuses until <state>/outputs/rtt-baseline.json has rtt_ms)
archs/d2/setup.sh synced        # Continuous synced tables (one sync pipeline for both)
archs/d2/setup.sh reader        # native PG role for the harness
archs/d2/setup.sh outputs
archs/d2/setup.sh install-state # copy control.sh/runbook.md/harness.yaml to <state>/archs/D2/ (+ repo pointer)
```

`utility_script.sql` is not in the repo: the docs page publishes it without a redistribution licence.
Source: <https://docs.databricks.com/aws/en/documents/utility_script.sql>, **version 1.7**, sha256
`8636499c79e0e1435aecd5e2f2ab4c5e4cb796d28a61b7ce8fc004ac0255a24c` (fetched 2026-12-23). `setup.sh sqlserver`
refuses a different file unless `LFC_UTILITY_ALLOW_NEW=1`.

## Start / stop / status

```sh
# <state>/archs/D2/control.sh works the same (it finds the repo via <state>/archs/D2/repo or D2_REPO)
archs/d2/control.sh start         # both pipelines, start-update full_refresh=false; waits until the updates are RUNNING
archs/d2/control.sh stop          # sync pipeline then LFC; waits for IDLE
archs/d2/control.sh status        # one JSON line; doesn't touch Lakebase
archs/d2/control.sh status --tables   # + synced-table states: WAKES a suspended Lakebase endpoint
archs/d2/control.sh stop-apply    # outage profile: stop only the Lakebase writer (sync pipeline)
archs/d2/control.sh start-apply
archs/d2/control.sh stop-capture  # alternative: stop LFC; CT changes back up on SQL Server (2-day retention)
archs/d2/control.sh start-capture
archs/d2/control.sh runmode [default|speed]   # tuned variant (speed = runMode SPEED, Beta)
archs/d2/smoke.sh --probes 5 --orders 3 --label default   # I/U/D smoke with per-hop timing
```

Start resumes from checkpoints. LFC keeps its change-tracking position in its own state, the sync pipeline
keeps its last processed Delta version, and neither re-snapshots (proof in the PR and
`<state>/archs/D2/restart-proof-*.json`). A full refresh happens only if you ask for one
(`full_refresh`/`full_refresh_selection`) or if CT retention (2 days) is exceeded while LFC is stopped.
**Don't leave LFC stopped for more than about 2 days**, or the CT window rolls over and LFC needs a full refresh.

## Smoke results (2026-12-23, `archs/d2/evidence/`)

Seconds from source commit (midpoint of send/ack) to visible. Delta = CDF `_commit_timestamp`,
which is whole seconds here, so the split is ±1 s. Lakebase = first 250 ms poll from the Mac that sees it.
Tunnel RTT at the time: p50 170 ms.

| Run mode | Table.op (n) | End-to-end p50 [min–max] | Source → Delta p50 | Delta → Lakebase p50 |
|---|---|---|---|---|
| default | probe.insert (5) | 33.9 [27.6–39.0] | 28.7 | 5.2 |
| default | probe.update (5) | 39.1 [33.5–45.5] | 34.8 | 4.4 |
| default | probe.delete (5) | 36.0 [29.6–42.2] | 31.1 | 4.9 |
| default | orders.insert/update/delete (3 each) | 32.8 / 33.0 / 35.4 [29.6–44.6] | 27.8 / 28.4 / 31.2 | 5.1 / 4.6 / 4.2 |
| speed | probe.insert (3) | 38.0 [34.8–39.3] | 32.8 | 5.2 |
| speed | probe.update (3) | 28.0 [24.8–31.3] | 24.4 | 3.6 |
| speed | probe.delete (3) | 28.0 [24.8–29.5] | 24.2 | 3.8 |
| speed | orders.insert/update/delete (1 each) | 32.5 / 29.5 / 26.5 | 29.2 / 27.1 / 23.6 | 3.3 / 2.5 / 2.9 |

- **Most of the latency is LFC** (CT extract → staging volume → Auto Loader → MERGE). In default mode LFC commits a
  MERGE about every 15–17 s, and changes sit about 20–40 s before they show in Delta. SPEED (the pipeline logs
  "Update optimized for latency." where default logs "optimized for large number of tables") shaved a few
  seconds on this tiny sample, but source → Delta still never went under about 21 s.
- **The synced table adds 2.5–6 s** (Delta commit → Lakebase row).
- Deletes are applied in both layers: a CDF `delete` row in Delta, then the row is gone in Postgres.
- Initial snapshot: 2 pre-existing `orders` rows were snapshotted on the first successful update (about 70 s
  from extractor start to snapshot complete for these tiny tables). The synced tables did their own initial
  load when created (ONLINE about 30 s later).
- Stop → start: the rows written while stopped were visible **125 s** after `control.sh start`, mostly
  serverless start-up (extractor connected about 25 s in, applier flows running about 100 s in). Restart proof:
  `evidence/restart-proof.json` (all 7 checks pass).

## Destroy (teardown phase only)

```sh
archs/d2/teardown.sh --yes [--sqlserver]    # synced tables, LFC pipeline, Lakebase catalog, connection, project (purge)
cd infra/stacks/arch-d2 && env -u DATABRICKS_WORKSPACE_ID TF_VAR_owner=alex.feng@databricks.com terraform destroy
```

## What bills while stopped

| Item | While stopped | Rate |
|---|---|---|
| LFC + sync pipelines | nothing (serverless, IDLE) | — |
| Lakebase compute | suspends 300 s after the last connection closes: after `control.sh stop` at 04:41:32Z on 2026-12-23 the endpoint went from `ACTIVE` to `IDLE` (suspended) at 04:46:25Z | $0 suspended (2 CU floor × $0.52/DBU list while active) |
| Lakebase storage | a few MB | `ENTERPRISE_DATABRICKS_STORAGE` $0.023/DSU (≈ $0/hr at this size) |
| LFC staging volume + Delta tables | KB–MB in S3 (workspace storage) | ≈ $0/hr |
| NCC private endpoint | the endpoint exists; Databricks bills private connectivity per GB processed ($0.01/GB, `PRIVATE_CONNECTIVITY_DATA_PROCESSED`); the hourly endpoint fee is "expected in the future" per the docs | $0/hr today while idle |
| NLB + endpoint service (shared-network stack, not D2's) | always on | NLB ≈ $0.0225/hr + LCU in us-west-2 (shared) |
| Mesh node, NAT (shared) | always on | shared-network stack |

So D2 itself costs about **$0/hr when stopped**. The always-on pieces (NLB, endpoint service, Mesh relay, NAT)
belong to the shared stack.

## Known quirks

- **Serverless picks up the NCC slowly.** After the workspace binding (03:48Z on 2026-12-23), a serverless
  job resolved the private-endpoint domain about 12 min later, but the LFC extractor (pipeline serverless) failed with
  `INGESTION_GATEWAY_CONNECTION_ERROR.INCORRECT_SOURCE_HOSTNAME_OR_PORT_SPECIFIED_FAILURE` / "Failed to reach source host"
  until about 20 min after (first TLS connection 04:08:41Z). The continuous pipeline retries on its own. The docs say rule
  changes reach serverless "within 10 minutes, but can take up to 24 hours".
- **Synced tables accept the LFC streaming tables directly.** No materialized-view hop is needed: LFC creates its
  destination streaming tables with `delta.enableChangeDataFeed=true` and `delta.enableRowTracking=true` (visible in
  `SHOW TBLPROPERTIES`, not in `tables get`), and `ALTER STREAMING TABLE ... SET TBLPROPERTIES` is rejected anyway.
- **Postgres types are owned by the sync pipeline.** Strings use `type_overrides` (`PG_SPECIFIC_TYPE_VARCHAR`) to get
  the contract's `varchar(n)`; `decimal(12,2)` becomes `numeric` without typmod; `datetime2(7)` becomes
  `timestamp with time zone` with microsecond precision; only PK columns are NOT NULL.
- **Tags.** The LFC pipeline carries `tags` {project, architecture}. The synced-table pipeline is service-managed and
  has no tags. Serverless billing tags need a budget policy, and creating one needs `CreateBudgetPolicyPermission`
  on the account, which this principal lacks. Until a human creates one, attribute cost with
  `system.billing.usage.usage_metadata.dlt_pipeline_id` (both pipelines) and `usage_metadata.project_id` (Lakebase).
- **Grants.** `lfc_ingest` has exactly the "Non-Azure databases" list from the privileges page, plus what
  `lakeflowSetupChangeTracking @User` grants (VIEW DEFINITION, VIEW CHANGE TRACKING on the two tables).
  `VIEW SERVER STATE` is not granted, because the page recommends it only for SCD type 2 on CT. EXECUTE on
  `lakeflowDetectPlatform`/`lakeflowUtilityVersion` (which `lakeflowFixPermissions` would add) was not needed.
- **`databricks postgres get-synced-table` wakes a suspended Lakebase endpoint** (IDLE → ACTIVE within 10 s, 04:52:36Z on 2026-12-23). `control.sh status` therefore skips it unless you pass `--tables`. During cold-start profiles, don't call `status --tables`, `setup.sh synced` or the synced-table UI/API.
- **Editing a continuous pipeline's spec starts an update by itself**, even when it is IDLE. `control.sh runmode` stops it again if it was stopped before the change. Run-mode changes in either direction were incremental (update `full_refresh=false`, no new snapshot directory).
- **`control.sh start` returns when the update is RUNNING, but data flows about 1.5 min later** (serverless start, extractor TLS connect, flow setup). `harness.yaml` sets `start_settle_s: 180`.
- **`DATABRICKS_WORKSPACE_ID` in the environment** overrides the profile and breaks the Terraform workspace provider;
  the scripts unset it.
- **`lakeflowDetectPlatform()` on the Linux container returns `ON_PREMISES`.** CT retention stays at 2 DAYS:
  `lakeflowSetupChangeTracking` only sets retention when CT is off at the database level.
