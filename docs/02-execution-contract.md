# SQL Server → Lakebase benchmark: execution contract

Status: rev 5 (2026-12-24). It turns the design in `01-architecture-options.md` into rules that every agent building or running part of the benchmark must follow. If this doc and `01` disagree on a fact about the architectures, `01` wins. On process, paths, naming and formats, this doc wins.

## 0. Plan-gate decisions (2026-12-23)

| Decision | Choice |
|---|---|
| Run scheduling | **Serial, one capture group at a time.** Group G1 = {D3, D4, X1}, which share one Debezium → MSK capture and run together. Then D2, D5, X2 and X3 each run alone. All other pipelines are stopped during a run |
| Cloudflare setup | Agents script it through the Cloudflare API on the Free plan. If the API token lacks a scope, fall back to a dashboard checklist for the human |
| Scope | The 7 core architectures only: D2, D3, D4, D5, X1, X2, X3. No low-RTT control, no D3-K, no D1 |
| PR flow | Stacked PRs. Each task opens its own PR. Later work branches off earlier unmerged branches. The human merges the stack in order |
| Final deliverable | `results.html` at the repo root: SVG architecture diagrams (each downloadable as PNG), the methodology, and findings for every architecture |

## 1. Paths and state

| What | Where |
|---|---|
| Main checkout (agents treat it as read-only, except for appending to `.env`) | `/Users/alex.feng/Documents/db-projects/sqlserver-onprem-lakebase-benchmark` |
| Local secrets (the only local copy) | `<main checkout>/.env`. Load it with a parser. Never `cat`, echo or print it, and never pass a value on argv where it would show up in output |
| Cloud-side secrets | AWS Secrets Manager / SSM in us-west-2 under `sqllb-bench/...` (for example `sqllb-bench/sqlserver/bench-user`, `sqllb-bench/lakebase/<arch>`) |
| Shared state dir (outside the repo, never committed) | `/Users/alex.feng/Documents/db-projects/sqllb-bench-state/` |
| Stack outputs | `<state>/outputs/<stack>.json`, written with `terraform output -json` after every apply |
| Per-architecture control | `<state>/archs/<ARCH>/control.sh {start\|stop\|status}` plus `<state>/archs/<ARCH>/runbook.md`. Each architecture's build task writes both and also commits copies to its PR |
| Raw results | `<state>/results/<ARCH>/<run_id>/`, also committed to the arch's PR under `results/<ARCH>/<run_id>/` |
| Run marker | `<state>/RUN_IN_PROGRESS`. While it exists, only the run that owns it may put load on SQL Server |
| Worktrees | `/Users/alex.feng/Documents/db-projects/sqllb-bench-worktrees/<task>` on branch `feat/<task>` |

**Terraform:** state goes in an S3 backend, bucket `sqllb-bench-tfstate-332745928618` (us-west-2, versioned, SSE, `use_lockfile = true`), key `<stack>/terraform.tfstate`. The foundation task creates the bucket and migrates `infra/aws` (stack `shared-network`) into it. Never keep local state in a worktree. Set `owner` with `TF_VAR_owner=alex.feng@databricks.com`, because `*.tfvars` is gitignored and missing in worktrees. Stack layout:
- `infra/aws`: stack `shared-network` (VPC, NAT, Mesh node, NLB + endpoint service, optional peering)
- `infra/stacks/capture-msk`: MSK Provisioned + MSK Connect Debezium source (shared by D3, D4, X1)
- `infra/stacks/arch-<id>`: per-architecture resources (lowercase id, e.g. `arch-x3`)

Read other stacks' outputs from `<state>/outputs/*.json` or with a `terraform_remote_state` S3 data source. Never copy IDs by hand.

**Docker on the Mac:** use named volumes only. No bind mounts into a worktree, because worktrees get removed. The compose project name is `sqllb-onprem`.

## 2. Naming, tags, accounts

- AWS account `332745928618`, region `us-west-2`, profile `aws-sandbox-field-eng_databricks-sandbox-admin`.
- Databricks workspace profile `sqlserver-lakebase`, account profile `fe-aws-account`. Always pass `--profile` explicitly.
- Resource name prefix: `sqllb-bench`.
- AWS tags on everything: `project=sqllb-bench`, `owner=alex.feng@databricks.com`, `architecture=<shared|capture-msk|d2|d3|d4|d5|x1|x2|x3|harness>`, `managed_by=terraform|script`.
- Databricks custom tags on every pipeline, cluster, job and warehouse: `project=sqllb-bench`, `architecture=<id>`.
- **One Lakebase project per architecture**, named `sqllb-<id>` (e.g. `sqllb-d2`). Autoscale **2–16 CU**, scale-to-zero **on**, suspend timeout **5 min**. Target database: the project's default database. Target schema `bench`.

## 3. Source and target schema

Both source databases, `bench_cdc` (CDC) and `bench_ct` (Change Tracking), have identical tables:

**`dbo.probe`**, the latency probes, written only by the probe harness

| Column | SQL Server type | Notes |
|---|---|---|
| `probe_id` | BIGINT, PK | Globally unique (run-scoped prefix) |
| `run_id` | VARCHAR(64) | Run identifier |
| `op_seq` | INT | 0 for the insert, incremented on each probe update |
| `client_sent_utc` | DATETIME2(7) | Harness clock at send time |
| `db_commit_utc` | DATETIME2(7) | `SYSUTCDATETIME()` at write time (cross-check only) |
| `payload` | VARCHAR(256) | Padding |

**`dbo.orders`**, the workload table, written by the workload generator

| Column | SQL Server type |
|---|---|
| `order_id` | BIGINT, PK |
| `customer_id` | INT |
| `status` | VARCHAR(16) |
| `amount` | DECIMAL(12,2) |
| `note` | NVARCHAR(400) NULL |
| `version` | INT |
| `updated_utc` | DATETIME2(7) |

The schema-change profile adds `orders.loyalty_tier VARCHAR(16) NULL` and then writes rows that use it.

- `bench_cdc`: CDC enabled on the database and on both tables, with SQL Server Agent on. The capture job's `pollinginterval` is **5 s for the default run and 1 s for the tuned run** (`sys.sp_cdc_change_job`). Every result records the value actually in effect.
- `bench_ct`: Change Tracking on the database (retention 2 days, auto cleanup on) and on both tables.
- The Lakebase target has the same columns in Postgres types with the same PKs, as `bench.probe` and `bench.orders`. Any architecture that can't use those names (for example synced tables, which take their names from UC) records the real target names in its runbook and in the harness config.
- A least-privilege SQL login, `bench_reader`, is used by capture agents (with the CDC/CT permissions each tool needs). A separate writer login is used by the harness and the workload generator.

## 4. Measurement method (implements `01` §4)

- **The probe harness runs as an ECS Fargate task in the benchmark VPC** (private subnets, reaching SQL Server through the Mesh route). It writes probes to SQL Server and polls the arch's Lakebase project every ~10 ms.
- Commit time = **midpoint of send and commit-ack** on the harness clock. `db_commit_utc` is recorded as a cross-check.
- Latency = first time visible in Lakebase − estimated commit time. Insert probes wait for the row to appear, update probes wait for the new `op_seq` to appear, and delete probes wait for the row to disappear.
- **Tunnel RTT** (harness ⇄ SQL Server `SELECT 1`) is sampled continuously during every run and reported next to every result.
- The **workload generator runs on the Mac**, next to SQL Server. It writes the same operations to `bench_cdc` and `bench_ct`.
- Report p50 / p95 / p99 / max and the sample count for every (architecture, profile, polling interval).

### Profiles (minimum durations)
1. Idle trickle: 1 probe/s, 10 min
2. Steady: 100 rows/s for 10 min, then 1,000 rows/s for 10 min, mixed I/U/D (60/30/10), with probes at 1/s throughout
3. Burst: 50k-row insert in one transaction. Measure time until the last row is visible and the probe latency during the drain
4. Hot-row: 200 updates/s spread over 10 rows, 5 min. Final-state correctness matters most here
5. Deletes: 10k deletes. Time until the last delete is applied
6. Outage/recovery: stop the apply engine (or block its path) for 10 min under 100 rows/s, then restore. Measure catch-up time and whether any data was lost
7. Schema change: add `loyalty_tier` under load. Record whether it propagates on its own, needs manual steps, or breaks the pipeline
8. Cold start: the steps in `01` §4 "Lakebase cold start and autoscaling" (suspendability, raw cold start ×3, end-to-end cold start, scale-up/down, N/A if it never suspends)

CDC architectures run the whole suite twice, at `pollinginterval` 5 s and 1 s. D2 (Change Tracking) runs it once.

### Correctness
After every profile, reconcile final state: row counts plus a per-row hash (SQL Server `HASHBYTES('MD5', …)` over a canonical string vs Postgres `md5(…)` over the same canonical string). Report mismatches by type: missing, extra, or different.

### Cost
- Databricks: `system.billing.usage` joined to `system.billing.list_prices`, filtered by the `project`/`architecture` custom tags and the Lakebase project, over each run window.
- AWS: Cost Explorer filtered by the `project` and `architecture` tags (tags must be activated as cost-allocation tags; note the ~24 h lag). Where tag data isn't available yet, use the published price × resource-hours and label the figure as an estimate.
- Shared infrastructure (Mesh node, NAT, NLB, MSK for G1) is split by share.
- Normalize to $/hour idle, $/million changes, and $/month at the steady 100 rows/s profile.

## 5. Run protocol (orchestrator-serialized)

The orchestrator dispatches one run at a time. A run agent:
1. Refuses to start if `<state>/RUN_IN_PROGRESS` exists. Otherwise it creates the marker (contents: arch, run_id, start time, agent title).
2. Calls `control.sh stop` for every other registered architecture, then `control.sh start` for its own.
3. Checks the shared path: tunnel RTT sample, `SELECT 1` through the Mesh route, NLB target health if relevant.
4. Runs profiles 1–8 (at both polling intervals for CDC architectures), reconciling after each profile.
5. Collects cost for the run window, writes results (§6), calls `control.sh stop` for its own architecture, and removes the marker.
6. If the run aborts, it still stops its own architecture and removes the marker, and writes a `FAILED.md` with the cause.

## 6. Result format

`results/<ARCH>/<run_id>/`:
- `summary.json`: one object with `arch`, `run_id`, `started_utc`, `ended_utc`, `capture` (`cdc|ct`), `pollinginterval_s`, `lakebase_project`, `harness_version` (git SHA), `rtt_ms` {p50,p95,p99}, `host` (Mac spec, Docker resources), plus `profiles[]`. Each profile entry has `name`, `n`, `latency_ms` {p50,p95,p99,max}, `throughput_rows_s`, `correctness` {source_rows, target_rows, missing, extra, different}, `notes`, and profile-specific fields (catch-up time, cold-start samples, schema-change outcome, CU min/max). Also `cost` {window_hours, databricks_usd, aws_usd, method, per_hour_idle_usd, per_million_changes_usd, per_month_steady_usd}
- `latencies.csv` (probe_id, profile, op, commit_est_utc, visible_utc, latency_ms), `rtt.csv`, `cu_timeline.csv`, `workload.log`, `notes.md` (anomalies and caveats in plain language)

## 7. Rules for every agent

- **The repo is PUBLIC.** Never commit or print secrets, tokens, passwords, tfstate, tfplan or `.env`. Scan the diff before pushing.
- Don't change shared infrastructure (SQL Server container, cloudflared, Mesh node, `shared-network` stack, `capture-msk` stack) unless your task owns it. Report problems instead.
- Don't touch another architecture's resources, except through its `control.sh` during your own run.
- While `RUN_IN_PROGRESS` exists and isn't yours, limit source writes to smoke checks of 10 rows or fewer, and don't restart anything shared.
- Stop always-on, expensive resources when you're not using them (clusters, DMS, ECS services, MSK Connect connectors). MSK Provisioned can't be stopped, only deleted, so leave it to the orchestrator's teardown.
- Every PR includes: IaC/code, a README or runbook, how to start/stop/destroy, and smoke-test evidence. No secrets.
- Finish with a structured report: what was built, PR URL, branch head SHA, gate results, smoke and latency evidence, cost-relevant resources left running, and open issues.

## 8. Addendum (rev 2, 2026-12-23): conventions from the verification explores

Research notes for every agent are in `<main checkout>/.polly/research/` (gitignored): `capture-compat.md`, `databricks-paths.md`, `cloudflare-api.md`.

| Topic | Convention |
|---|---|
| UC catalog | `lakebase_sqlserver_catalog`, an isolated managed catalog where the user has ALL_PRIVILEGES + MANAGE. One schema per architecture, `sqllb_<id>`, plus `sqllb_<id>_staging` where needed. Checkpoints go in a UC volume `sqllb_<id>.checkpoints` |
| Lakebase CLI | `databricks postgres ...` (autoscaling projects), never `databricks database`. Set the endpoint's 2–16 CU and 300 s suspend explicitly, then read them back and check them, because the production branch defaults to a 24 h suspend. Delete with `--purge`, since soft-deleted IDs stay reserved for 7 days |
| Lakebase auth for external writers | A native PG role created over an OAuth session (`CREATE ROLE … LOGIN PASSWORD`), with the password stored in Secrets Manager `sqllb-bench/lakebase/<id>` and appended to `.env`. Spark writers use OAuth (the running identity) |
| Debezium | **3.8.0.Final** everywhere. MSK Connect workers on Kafka Connect **3.9.x**. Debezium Server image `quay.io/debezium/server:3.8.0.Final` (it has both `jdbc` and Databricks `zerobus` sinks) |
| AWS DMS | Engine **3.6.1**. Measure both the low-latency settings (`BatchApplyEnabled=false`) and the batch-apply settings |
| Databricks service principal | One shared SP, `sqllb-bench-sp` (OAuth M2M), for Zerobus and any job that needs one. Its secret goes in Secrets Manager `sqllb-bench/databricks/sp` and `.env`. Whichever task needs it first creates it. Creation must be idempotent |
| NCC | One account-level NCC, `sqllb-bench-ncc`, owned by the D2 task. Domain `sqlserver.onprem.sqllb-bench.internal` |
| cloudflared | The Docker cloudflared must be the **only** connector for `onprem-sqlserver`. A native launchd connector on the Mac blackholes traffic to 172.28.0.10 |
| Waiting on prerequisites | If `<state>/outputs/shared-network.json` or `<state>/outputs/rtt-baseline.json` doesn't exist yet, write and validate your IaC/code first. Then poll for the file every 3–5 min, for up to 4 h, before applying or smoke-testing |

## 9. Addendum (rev 3, 2026-12-23): orchestrator decisions from the first reviews

| Topic | Decision |
|---|---|
| Capture-mechanism changes | No task may enable replication, distributors, publications or Log Reader Agents, enable/disable CDC or CT, or change the recovery model on the shared SQL Server, except X3 inside its own run window via `archs/x3/control.sh prepare` / `stop`. Those must restore the exact prior capture-job settings. (Incident: X3's DMS publication replaced `cdc.bench_cdc_capture` with a Log Reader Agent between 04:06 and 04:47Z.) |
| X3 and pollinginterval | DMS on self-managed SQL Server needs MS-Replication for PK tables, so X3 is captured by the Log Reader Agent (5 s profile), not by the CDC capture job. X3 does not take part in the 5 s / 1 s pollinginterval experiment. Its tuned knob is `x3-lowlat` vs `x3-batch` |
| Profile 7 (schema change), CDC sources | Standard SQL Server procedure: `ALTER TABLE dbo.orders ADD loyalty_tier VARCHAR(16) NULL`, then create a second capture instance `dbo_orders_v2` (same role/filegroup/net-changes as `dbo_orders`), then write rows that use the column. Restore afterwards: disable capture instance `dbo_orders_v2`, `ALTER TABLE dbo.orders DROP COLUMN loyalty_tier`, then check that `dbo_orders` and the capture job are intact. Profile 7 runs **only as the last profile of an architecture's last variant run** (once for the whole G1 group), because the architecture under test switches to `_v2`. Stopped architectures stay on `dbo_orders` throughout. The harness owns the hook and the restore |
| Profile 7, CT source (D2) | `ALTER TABLE … ADD`, write, then `ALTER TABLE … DROP COLUMN` after D2's last run |
| Lakebase target ownership | The apply engine's role owns the target tables (`ALTER TABLE … OWNER TO <apply role>`), so schema evolution can `ALTER` them |
| Debezium snapshot | `snapshot.isolation.mode=read_committed` for every Debezium reader, so a snapshot never locks shared source tables |
| Tombstones | Debezium Server sinks (X2, D5): `tombstones.on.delete=false`, since there is no Kafka compaction and deletes are applied from `op=d`. Kafka (MSK capture): keep `true` |
| Images | Every container image is pinned **by digest** in ECR. No downloads at task start (drivers/config baked in or injected through env/secrets). Build in AWS or push from the Mac, whichever works |
| ECS cost attribution | `propagate_tags = "SERVICE"` and `enable_ecs_managed_tags = true` on every ECS service, so Fargate tasks carry the `architecture` tag |
| harness.yaml | Must load with the probe harness's own config loader. Use the validator the harness publishes at `<state>/tools/validate-harness-config.sh <file>`. Caveats go in the `caveats:` list |
| Smoke results | Build-time smoke results go under `results/<ARCH>/smoke/...` with `"kind": "smoke"` and record the capture agent and pollinginterval in effect. Only orchestrated runs write §6 results under `results/<ARCH>/<run_id>/` |

## 10. Addendum (rev 4, 2026-12-23): decisions from the build reviews

| Topic | Decision |
|---|---|
| Shared-source lock | Any file matching `<state>/*_WINDOW` (for example `X3_PROOF_WINDOW`, `D4_SMOKE_WINDOW`, `CAPTURE_PROOF_WINDOW`) means a build is writing to, or changing, the shared SQL Server or the shared capture. Create it atomically (noclobber or mkdir) and only when no other `*_WINDOW` file and no `RUN_IN_PROGRESS` exists. Remove it in a trap. Never hold it while idle. The harness waits up to 45 min for these files to clear before it takes `RUN_IN_PROGRESS`. Inside a harness run, `RUN_IN_PROGRESS` is the lock, and X3's `prepare` does not create a window |
| Capture gate | The harness refuses to start a run, or to start the next profile, for any architecture other than X3 unless the CDC capture job exists and is running, `bench_cdc` is not published, and no distributor, `distribution` DB or publication exists |
| Warm-up | After `start`, and after each variant's `commands`, the harness writes a few warm-up probe rows and waits until they are visible, then begins profile 1. Warm-up rows are excluded from stats and change counts. The first-visible warm-up latency is reported separately per variant as "first change after start". Reason: DMS takes about 70 s after a fresh start to map tables, D4's first micro-batch takes about 35 s on a cold cluster, and both would otherwise land in profile 1 |
| Lakebase wake-ups | `databricks postgres get-synced-table` connects to the Lakebase compute and wakes it. Control and status paths read Lakebase state only through `postgres get-endpoint`, and use `get-synced-table` only in setup, teardown and explicit diagnostics |
| Spark writer auth (D3, D4) | Deviation from §8: Spark writers use a native PG role whose password sits in the Databricks secret scope and Secrets Manager. OAuth tokens expire hourly on long-running streams |
| D4 trigger sweep | The G1 run uses `D4_TRIGGER=1 second`. A separate D4-only run, `archs/d4/harness-trigger-sweep.yaml`, covers `5 seconds` and `10 seconds` at pollinginterval 5, with profiles 1–6 and 8; profile 7 is G1 only. That file's pre/post hooks start and stop CAPTURE-MSK |
| D3/D4 compute | Jobs compute, identical for D3 and D4 so costs are comparable: m6i.xlarge driver + 1× c6i.xlarge worker, `spark.driver.extraJavaOptions` = `-XX:ReservedCodeCacheSize=512m -XX:+UseCodeCacheFlushing -XX:-UseParallelGC -XX:+UseG1GC -XX:+ExplicitGCInvokesConcurrent` (`-XX:-UseParallelGC` because Databricks' own driver options select ParallelGC, and JDK 21 refuses to start with two collectors), cluster logs on. Running cost uses 0.20 $/DBU × DBU/h + EC2 on-demand. History: the first G1 run (20261224T002407Z) used an m6i.large driver and hit 27–59 s stop-the-world full GCs (CodeCache threshold and `System.gc()`), which caused D4's latency tail and D3's single steady outlier; it is kept as the before-fix baseline |
| Billing | `system.billing` filters use workspace id `7474653045314606` (checked: the SDK's id has no billing rows) |
| Stop resilience | Every architecture's `stop` is called with `check=True` at the start of every other architecture's run. It must stay within the lead's `stop_timeout_s` (about 870 s or less), retry transient describe errors, and succeed when compute reaches zero whatever the rollout state |
| AWS credentials | Before publishing or starting anything that can't be stopped without AWS, check that the SSO session has at least 2 h left. An expired SSO token once left `bench_cdc` published from 09:09 to 10:54Z |
| Installed control bundles | The harness runs `<state>/archs/<ARCH>/control.sh` with cwd `<state>/archs/<ARCH>` and calls every other architecture's `stop` at the start of each run, so each install must be a self-contained bundle. It may read only the bundle itself, `<state>/**`, the main checkout's `.env` (through a `MAIN_CHECKOUT` file next to a bundled, unmodified `scripts/lib/env.sh`), and CLIs on PATH. No `git` calls of its own (the bundled `env.sh` may run `git -C <main checkout>`, which is permanent), no paths into `sqllb-bench-worktrees/`, no `../..` from its own location. The install step stages the files, runs `bash -n`, refuses if any file mentions `sqllb-bench-worktrees`, writes a `MANIFEST` (source commit, dirty flag, sha256 per file) and replaces files by writing a temp copy and renaming it into place (helpers first, `control.sh` last). It refuses to run while `RUN_IN_PROGRESS` or another build's `*_WINDOW` exists, then runs `status` from `/tmp`. Install CAPTURE-MSK and X1 only from `feat/capture-msk-x1` or main, because the D3 and D4 worktrees carry older copies. Reason: X3's installed `control.sh` couldn't find its helpers (every `stop` would have aborted other runs), and D2's ran code from a git worktree |
