# sqllb-bench harness

Measures end-to-end change latency, correctness and cost for each SQL Server → Lakebase architecture
(`docs/01-architecture-options.md` §4, `docs/02-execution-contract.md` §3–§6). Python 3.12, managed with `uv`,
CLI `sqllb-bench`.

```sh
cd harness
UV_FROZEN=1 uv run pytest tests/unit      # no venv needed beforehand; uv creates it
UV_FROZEN=1 uv run sqllb-bench --help
```

### Package index (this Mac blocks pypi.org)

On the benchmark Mac, `pypi.org` refuses connections (from the host and from Docker), `files.pythonhosted.org` is
reachable, and `~/.config/uv/uv.toml` points uv at an internal mirror (`[[index]] default = true`). The setup below
needs **no mirror and no `UV_INDEX`** for anything except changing dependencies:

* `uv.lock` pins every package by exact `files.pythonhosted.org` URL and hash, so installing never queries an index.
* The build backend is `uv_build`, which uv (≥ 0.9; tested with 0.13.5) runs in-process, so the package itself builds
  without a download. Earlier revisions used hatchling, which uv had to fetch from `pypi.org`: that is why
  `UV_FROZEN=1 uv run pytest tests/unit` failed on a fresh clone.
* `pyproject.toml` declares public PyPI as the default index, so the lock stays public and `uv lock --check` passes.
* `UV_FROZEN=1` is recommended: uv then never re-resolves. Verified 2026-12-23 in a fresh `git clone` with no `.venv`
  and `UV_INDEX` unset: `UV_FROZEN=1 uv run pytest tests/unit` and plain `uv run pytest tests/unit` both passed,
  and `uv.lock` was unchanged.
* The container image installs the same pinned dependencies (`uv sync --frozen --no-dev --no-install-project`) and
  never needs an index either.

**Changing dependencies on this Mac** (the only step that needs the mirror). Resolve through it, then point the lock
back at public PyPI. The mirror serves pypi.org's paths 1:1 and the hashes don't change:

```sh
cd harness
MIRROR=$(python3 -c 'import tomllib,os; print(tomllib.load(open(os.path.expanduser("~/.config/uv/uv.toml"),"rb"))["index"][0]["url"])')
BASE="${MIRROR%/simple*}"
uv lock --index "$MIRROR"                       # add --upgrade-package <name> to force a re-resolve
sed -i '' "s#${BASE}/simple/#https://pypi.org/simple#g; s#${BASE}/simple#https://pypi.org/simple#g; \
           s#${BASE}/packages/#https://files.pythonhosted.org/packages/#g" uv.lock
grep -c "${BASE#https://}" uv.lock              # must print 0 before committing (the repo is public)
uv lock --check --offline && UV_FROZEN=1 uv run pytest tests/unit
```

## 1. How the harness is laid out

```
             Mac ("on-prem")                                 AWS us-west-2, benchmark VPC (private subnets)
 ┌──────────────────────────────────────────┐             ┌──────────────────────────────────────────────┐
 │ sqllb-bench run  (coordinator)            │  ecs:RunTask│ ECS Fargate task "probe" (sqllb-bench agent) │
 │  ├─ RUN_IN_PROGRESS marker, control.sh    │────────────▶│  ├─ probe writer ──▶ SQL Server dbo.probe     │
 │  ├─ workload generator ──▶ bench_cdc +    │             │  │    (Mesh route to 172.28.0.10:1433)        │
 │  │                          bench_ct      │             │  ├─ poller (~10 ms) ──▶ Lakebase bench.probe  │
 │  ├─ reconcile (SQL Server vs Lakebase)    │   S3 session│  ├─ RTT sampler: SELECT 1 every 1 s           │
 │  ├─ CU/state timeline (Databricks API)    │◀═══════════▶│  └─ commands: cold start, row-count watches  │
 │  └─ cost (system.billing, Cost Explorer)  │  prefix     └──────────────────────────────────────────────┘
 └──────────────────────────────────────────┘
```

* **The probe agent runs in AWS**, next to Lakebase, so a visibility check is a ~1–2 ms query. It writes probes to
  SQL Server through the same tunnel the capture agents use and samples that tunnel's RTT continuously.
* **The workload generator runs on the Mac**, next to SQL Server (like an on-prem app). Every operation is written
  identically to `bench_cdc` and `bench_ct`.
* **The Mac never needs inbound access.** It starts the task with `ecs:RunTask` (cluster `sqllb-bench`, task
  definition `sqllb-bench-harness`, private subnets, no public IP) and overrides the container command to
  `sqllb-bench agent --session-uri s3://sqllb-bench-harness-<acct>/sessions/<ARCH>/<run_id>/`. Everything else
  flows through that S3 prefix:

  | Object | Writer | Purpose |
  |---|---|---|
  | `spec.json` | Mac, once | run id, probe settings, connection **references** (never secrets) |
  | `control.json` | Mac, on change | phase label, probing on/off, Lakebase connected, stop, queued commands |
  | `status.json` | agent, every 5 s | READY / RUNNING / DRAINING / DONE / FAILED, counters, last RTT |
  | `results/<cmd>.json` | agent | outcome of each command (raw/e2e cold start, row-count watch) |
  | `latencies.csv`, `rtt.csv`, `events.csv` | agent, every 30 s + at exit | raw measurements |

  The agent resolves credential references itself (task role: Secrets Manager read on `sqllb-bench/*`).
  `--runner local` runs the same agent on a thread on the Mac (debugging, integration test).

## 2. Measurement method

**Probes** (`dbo.probe` in the arch's source DB, contract §3). One op per probe id is in flight at a time, cycling
insert → update → delete (`probe.op_cycle`). Updates and deletes are only issued on rows whose previous op has been
*observed* in the target, so "row gone" can never be satisfied by a row that never arrived.

| Op | Visible when |
|---|---|
| insert | the row appears in the target |
| update | the target row's `op_seq` reaches the new value |
| delete | the row is gone from the target |

* **Commit time** = midpoint of *send* and *commit-ack* on the agent's clock. Each probe is one autocommit statement
  (`INSERT … OUTPUT inserted.db_commit_utc`), so the ack arrives after the commit. The error is half the RTT
  asymmetry. `db_commit_utc` (`SYSUTCDATETIME()` in the same statement) is kept as a cross-check; it runs on the
  Docker VM's clock, so a constant offset is clock skew, not latency.
* **Clock**: one wall-clock anchor taken at start, then `time.monotonic_ns()`. Latency maths uses only monotonic
  differences, so NTP steps cannot distort it.
* **Visible time** = midpoint of the poll query that first saw the change. The poll runs every `probe.poll_interval_ms`
  (10 ms) over all pending ids at once.
* **Latency** = visible − commit estimate. Probes not visible within `probe.timeout_s` (30 min) are recorded as
  `timeout`.
* **Robustness**: a lost Lakebase connection (cold start, failover, idle kill) is logged in `events.csv` (`error`,
  then `reconnect` with the downtime) and re-opened with backoff; pending probes simply wait. A failed SQL Server
  write is recorded as `write_error`, and that row is never touched again.
* **Tunnel RTT**: `SELECT 1` on its own connection every `probe.rtt_interval_ms`. p50/p95/p99 go into
  `summary.json` next to every result.
* Source timestamps are microsecond-clean (`db_commit_utc` is stored as `CAST(SYSUTCDATETIME() AS datetime2(6))`),
  so apply engines that truncate and ones that round to `timestamp(6)` produce identical values.

## 3. A run end to end (`sqllb-bench run`)

```sh
sqllb-bench run --arch x2 [--variant pi5,pi1 | --pollinginterval 5|1] [--profiles 1-8]   # <state>/archs/X2/harness.yaml
sqllb-bench run --group G1                       # D3 + D4 + X1 measured together against one capture
sqllb-bench run --group G1 --aws-session-ends 2026-12-25T08:00Z   # refuse if the SSO session would end first
```

**AWS SSO session guard**, first of all (before the Cloudflare check, `RUN_IN_PROGRESS` or any `control.sh`).
A G1 run (2026-12-24) died at stage `profile:outage` when the AWS SSO session ended about 8 h after login: the
CLI's cached role credentials ran out and X1's `control.sh outage-start` could not call AWS. The harness can't read
when the SSO *session* ends. The CLI cache's `expiresAt` is only the 1-hour access token, which the CLI refreshes
silently until the session itself is over. So you pass it:

* `--aws-session-ends <UTC>` (ISO-8601, e.g. `2026-12-25T08:00Z`; no offset = UTC), or env
  `SQLLB_AWS_SESSION_ENDS`. It's your `aws sso login` time plus the permission set's session duration. Log in
  right before a long run.
* The harness estimates the run from the selected variants and profiles: `run_estimate.start_s` per started
  component (members + shared), then per variant `variant_setup_s` + each planned profile (profile 7 only in the
  last variant) + `per_profile_overhead_s` + `collect_s`, then `teardown_s`. A profile's own time comes from
  `run_estimate.profiles_s.<name>` if set, else from its `profiles.*` config (e.g. outage = warmup + outage + post
  + 600 s for the cut/restore commands; coldstart = `max_idle_wait_s` + 330 s per raw/e2e sample + 300 s). The
  defaults give **6.47 h for a full G1 run**. In a group the lead member's `run_estimate` applies.
* **Refused** (exit 2) unless the estimated end is at least `run_estimate.margin_s` (30 min) before the session
  end. The message has the estimate, the session end and what to do (log in again, fewer profiles/variants, or
  tune `run_estimate`). It's checked again after the shared-source wait if the run had to wait for a `*_WINDOW`.
* **Not given:** the estimate and a `WARNING:` line are logged, and the run goes ahead.
* `summary.json` `preflight.aws_session` records the estimate, its breakdown, the session end, its source and the
  verdict (`ok` / `unchecked`).

0. **Cloudflare Free-plan preflight**, before anything else. The harness runs `<cloudflare.script> plan --json`
   (default `<state>/tools/cloudflare/status.sh`). The timeout is `cloudflare.timeout_s` (60 s), and the script
   runs in its own process group, which is stopped on a timeout like a control command. The script prints one JSON
   object `{ok, measured_utc, billing: free|paid|unknown, checks: [{name, ok, expected, actual, detail}]}`; `ok`
   is true exactly when it exits 0.
   * **Where the tool comes from.** `status.sh plan` is committed in `scripts/cloudflare/` on the Cloudflare
     plan-check branch, which is stacked on the foundation branch. The foundation's own `status.sh` has no `plan`
     subcommand. Install or refresh it with `scripts/cloudflare/install-tools.sh` from that checkout. The script
     copies `status.sh`, `lib.sh` and the `.env` parser (`scripts/lib/env.sh`) to `<state>/tools/cloudflare/`,
     and writes a `MANIFEST` (source commit, install time, sha256 of each file). The token is read from the main
     checkout's `.env` by that parser and never passed on argv, and every API call is a GET. The harness records
     the MANIFEST in `preflight.cloudflare.tool`. It adds a caveat if the installed `status.sh` no longer matches
     its sha256, or if it was installed from uncommitted changes.
   * **Refused** (exit 2, before `RUN_IN_PROGRESS` or any `control.sh`) only on an **explicit `ok: false`**, or
     a **timeout**. `ok: false` can mean an unhealthy or native darwin connector, a plan that isn't Free, an API
     error, or missing configuration. The error lists the failing checks (`name: expected …, actual …
     (detail)`), and the run log keeps the full JSON.
   * **Not verified, run proceeds**, with a `WARNING:` line in the run log and a caveat in `summary.json`. This
     covers a missing script, a script without `plan` support (for example the foundation's `status.sh`, which
     prints its usage and exits 1), stdout that isn't one JSON object, a report without a boolean `ok`, or
     `ok: true` with a non-zero exit. `preflight.cloudflare.verdict` is `unverified` and `warning` says why.
   * `--skip-cloudflare-check` doesn't run the check, at the start or at the end. `summary.json` then gets a
     caveat saying the plan wasn't verified.
   * The output is archived as `cloudflare_plan.json` in every result dir of the run: the script's JSON verbatim,
     or a harness record with `ok: null` when there was no usable report. `summary.json` `preflight.cloudflare`
     records `verdict` (`pass`/`unverified`), `billing`, `ok`, `measured_utc`, `rc`, `failing_checks`,
     `warning` and `tool`.
   * **Billing can't be verified with this token.** Reading account subscriptions needs Billing Read, which the
     sqllb-bench API token deliberately doesn't have. `/subscriptions` returns HTTP 403, so `status.sh` reports
     `billing: "unknown"`, and that is allowed. Every run therefore carries a caveat that whether the account has
     paid billing enabled was not verified. The other Free-plan checks still run: seats, the tunnel and its
     connectors, the Mesh node, routes, devices and profiles, and the paid-feature tripwires.
   * **At the end** (after teardown, before the marker is removed, also after a failed run) the check runs again.
     The JSON goes into `cloudflare_plan_end.json` and the record into `summary.json` `cloudflare_end`. Nothing
     there fails the run. An `ok: false`, a timeout, or a check that can no longer be verified is recorded as a
     caveat in `summary.json` and `notes.md` and in the run log. So is a billing status that changed during the
     run. A check that was already unverified at the start isn't reported twice.
1. **Shared-source lock** (see [The shared-source lock](#the-shared-source-lock-run_in_progress-and-_window)).
   It refuses at once if `<state>/RUN_IN_PROGRESS` exists. While any `<state>/*_WINDOW` file exists it logs each
   file's contents and waits, checking every 30 s (`--window-wait-min`, default 45; `--window-poll-s`). If a
   window is still there when the wait ends, it refuses (exit 2). Then it creates the marker atomically
   (`O_EXCL`) with the arch or group, run_id, start time, agent title, pid and host, and checks the windows once
   more. If one appeared in between, it releases the marker and goes back to waiting. `summary.json` records
   how long it waited and which windows it saw (`shared_source_lock`).
2. **Isolation.** `control.sh stop` for every other directory in `<state>/archs/*/control.sh`. A group run keeps
   its members and its `shared` components (G1: `CAPTURE-MSK`); the shared components are started first.
   Scripts get `SQLLB_ARCH`, `SQLLB_STATE_DIR`, `SQLLB_RUN_ID`, `SQLLB_VARIANT` and the variant's `env`.
   Each control command and `exec` hook runs in its own session and process group. On a timeout, or if the
   harness is interrupted, the whole group is stopped (SIGTERM, then SIGKILL after 10 s) and the run log says
   which. So a slow `X3 control.sh stop` (it restores the shared source) is never left running unsupervised.
3. **`pre_run` hooks**, then `control.sh start` for each member (with the first variant's env).
4. **Per variant** (the tuned knob, in declared order). CDC archs default to `pi5` then `pi1`, applied by the
   harness via `sp_cdc_change_job` with a capture-job restart and the value read back from `msdb.dbo.cdc_jobs`.
   Others run once (`default`). Each variant gets its own result directory, `<run_id>-<variant>`, or just
   `<run_id>` if only one variant is declared.
   * Variant `commands` (e.g. D2 `runmode speed`, X3 `stop`/`prepare` under `X3_VARIANT=batch`).
   * **Capture-state gate (contract §9).** `sys.databases` (published / CDC / recovery model),
     `msdb.dbo.cdc_jobs`, the capture job's Agent state, Log Reader Agent jobs, the `dbo.orders` capture instances
     and Change Tracking are read and recorded in `summary.json` (`capture_state`, `captured_by`). A run whose
     `capture_agent` isn't `log_reader_agent` (everything except X3) **fails fast** if any of these is true:
     `bench_cdc` is published, a replication Distributor is configured, the `distribution` database exists,
     `bench_cdc` has publication metadata, or the capture job is missing. These are the same checks X3's own
     restore verifies. A `cdc_capture_job` run also needs the capture job **running**. X3 is exempt because its
     `prepare` publishes `bench_cdc` inside its own window. Any run fails fast on leftovers of an unfinished schema
     change. The gate runs again **right before every profile**, and each profile entry records `captured_by` and
     `capture_checked_utc`.
   * Per member: Lakebase endpoint check (2–16 CU, 300 s suspend), CU/state timeline (every 5 s), and its **own
     probe agent**. Members of a group share one workload; each agent writes its own probe ids.
   * **Preflight**: READY needs a successful `SELECT 1` through the Mesh route and a Lakebase query, then ≥3 RTT
     samples. Arches with `check_nlb_health: true` (D2) also need a healthy NLB target.
   * **Warm-up** (`warmup:`, on by default). Several pipelines pay a one-off cost on the first change after a
     start: X3/DMS spends about 70 s on table mapping, and D4 has a cold first micro-batch of about 35 s. The
     warm-up absorbs that before anything is measured. It runs once per variant, after `control.sh start` and
     the variant's `commands`, inside RUN_IN_PROGRESS. Each member's probe agent writes `warmup.rows` (default 3)
     probe inserts through the normal probe path (same writer, connection and write lock), with probing off.
     Each row is written `warmup.interval_s` (default 5 s) after the previous one, and only once the previous
     one is visible in the target.
     * **Timeout:** the whole warm-up must finish within `warmup.timeout_s` (default 600 s) of its start. If a
       row is not visible by then, the row is recorded as a timeout and the variant fails with `FAILED.md`
       stage `warmup`.
     * **Recorded:** `summary.json` `warmup: {rows, first_visible_ms, max_visible_ms, …}` per variant.
       `first_visible_ms` is the latency of the first change after start, which is a finding in its own right.
     * **Excluded:** warm-up probes are labelled `warmup` and flagged `warmup=1` in `latencies.csv`. They are
       left out of every latency stat and of `changes`, and `changes_breakdown.warmup_probe_writes_excluded`
       reports how many there were. The measured probe cycle never updates or deletes a warm-up row.
     * **Reconcile:** it compares full table state, so warm-up rows are just rows.
     * **Disabling:** `warmup: {enabled: false}` turns it off. The validator then warns that profile 1 includes
       any first-change cost.
     * **Only once per variant.** The warm-up is not repeated after profile 6 restores the apply path
       (`control.sh outage_end`), or after profile 8 lets the Lakebase compute suspend and wakes it again. (The
       pre-profile warm state below only wakes a compute that is `IDLE`; it doesn't re-warm a pipeline.)
       Profiles 6 and 8 measure those effects themselves. Profile 7 (schema change) runs last, straight after
       profile 8, so its latencies (`probes_after_change`) and its outcome **can include
       first-change-after-restore effects**: a pipeline or target connection re-warming after the outage restore
       or the cold start. Read profile 7's numbers with that in mind.
   * **Pre-profile warm state** (`pre_profile_warmup:`, on by default). While one member settles, another's
     Lakebase can suspend: in G1, X1's compute suspended five times while D4 settled, so X1 started profiles on a
     cold compute. Right before each profile except coldstart (after the capture gate; never inside a profile, so
     not between the outage profile's own pre-period and the cut), each Lakebase member's endpoint state is read
     with **get-endpoint** (`LakebaseManager.endpoint_state`; never get-synced-table, which wakes the compute).
     A member whose compute is `IDLE` gets a `pre_profile_warmup.rows` (1) row warm-up through its probe agent,
     labelled `prewarm_<profile>`, flagged `warmup=1` and left out of every stat and of `changes`. Each profile
     entry records `pre_profile_state` (`current_state`, `action`: `none` / `warmup` / `skipped`, and the
     warm-up's result). A warm-up row that isn't visible within `timeout_s` is noted, not fatal.
   * The profiles, each followed by **reconcile** per member (below). **Profile 7 runs only in the last declared
     variant, as its last profile** (once per group, since the arch under test switches to `dbo_orders_v2`).
     Earlier variants record it under `profiles_skipped`.
   * Agents stop and drain (in-flight probes finish or time out), outputs are downloaded, CloudWatch `metrics`
     and cost are collected, then `summary.json`, `notes.md` and `cost_detail.json` are written; then the variant's
     `reset_commands`.
5. **Teardown, always.**
   * `control.sh stop` for each member, then the shared components.
   * The **schema-change restore** if profile 7 ran, after the arch is stopped. CDC: disable `dbo_orders_v2`,
     `DROP COLUMN loyalty_tier`, then verify that `dbo_orders` is the only capture instance and the capture job is
     running. CT: `DROP COLUMN`. The result goes into the profile entry's `schema_change.restore`.
   * `schema_revert_hook`, `post_run` hooks, the end-of-run `capture_state_end`, and the marker removed.
6. **On any failure** (including Ctrl-C) the probe tasks are stopped (`ecs:StopTask` if they don't exit), whatever
   was collected is saved, `summary.json` gets `status: failed`, and `FAILED.md` records the stage, cause and
   traceback. The completed profiles' stats and `notes.md` are then derived from the saved files, as
   `sqllb-bench summarize` would (`derived.via: "run (after failure)"`). Teardown (step 5) still runs, and teardown
   errors are appended to `FAILED.md`.

### The shared-source lock (`RUN_IN_PROGRESS` and `*_WINDOW`)

Every build shares one SQL Server, so two files in `<state>/` say who is using it.

* **`RUN_IN_PROGRESS`** belongs to `sqllb-bench run`. Only the run that owns it may load SQL Server or change its
  capture setup. The harness creates and removes it. Other tools (`workload`, `set-polling-interval`,
  `schema-restore`, X3's `resume`) refuse while it exists.
* **`<NAME>_WINDOW`** is for any other build that needs the shared source outside a harness run: a proof, a smoke
  or a manual experiment. Examples are `X3_PROOF_WINDOW` and `D4_SMOKE_WINDOW`. Any file in `<state>/` whose name
  ends in `_WINDOW` counts, whatever it contains. While one exists, `sqllb-bench run` waits (bounded, default
  45 min) and the manual commands above refuse.

How to open a window from another build:

1. Check that `RUN_IN_PROGRESS` does not exist. If it does, wait for it to go away.
2. Create the file atomically, e.g. `set -o noclobber; echo "..." > "$STATE/X3_PROOF_WINDOW"`. Put a few
   `key=value` lines in it: who (build or agent), `started_utc`, purpose, and a git head. The harness copies them
   into its run log and `summary.json`.
3. Check `RUN_IN_PROGRESS` once more. If a run took it in between, delete your window and wait. Each side checks
   the other after creating its own file, so whichever side created its file second always backs off.
4. Restore whatever you changed on the source, then delete the window file. Keep windows short: a run waits only
   45 minutes before refusing to start.

### Profiles (`profiles:` in the arch config; defaults are the contract minimums)

| # | Name | What the harness does | Profile-specific result fields |
|---|---|---|---|
| 1 | `idle` | 1 probe/s, no workload, 10 min | |
| 2 | `steady` | 100 rows/s for 10 min, then 1,000 rows/s for 10 min, I/U/D 60/30/10, probes throughout | `phases[]` with per-rate latency and achieved rate |
| 3 | `burst` | 50k-row insert in **one** transaction per DB. The agent watches `count(*)` over the id range (posted before the commit) | `burst.time_to_first_visible_s`, `time_to_last_visible_s` |
| 4 | `hot_row` | 200 updates/s spread over 10 rows for 5 min | correctness (final state) |
| 5 | `deletes` | seeds 10k rows (waits until visible), then deletes them in 1k-row txns; the agent watches for count = 0 | `deletes.time_to_last_delete_s` |
| 6 | `outage` | 100 rows/s; after 60 s `control.sh outage_start` (default `stop`), 10 min later `outage_end` (default `start`), then 5 min more | `outage.catchup_s` (last pre-restore probe visible − restore start), `catchup_from_restore_done_s` (− restore command done; signed, negative = caught up before the command returned; X1's restore is a 49 s ECS sink start), `backlog` (workload ops from workload.log and this agent's probes written from the cut to the restore start and to the restore done), `data_lost` + `data_lost_basis` (below) |
| 7 | `schema_change` | **last variant only, last profile.** Under 100 rows/s the harness hook runs `ALTER TABLE dbo.orders ADD loyalty_tier VARCHAR(16) NULL` on the arch's source DB only. For CDC it then creates capture instance `dbo_orders_v2` with dbo_orders' role / filegroup / net-changes. Then the arch's optional `schema_change_hook`, then rows that use the column (only on that DB). The target's columns are polled. Restored in the teardown. Runs straight after profile 8, without a new variant warm-up (only the pre-profile one if the compute is `IDLE`), so it can include first-change-after-restore effects (see Warm-up) | `schema_change.outcome`: `propagated_automatically` / `propagated_with_manual_steps` / `column_added_no_values_yet` / `not_propagated_pipeline_ok` / `pipeline_broken`; `capture_instance_v2`, `mirrored_from`, `restore{steps, verify}` |
| 8 | `coldstart` | 01 §4 items 1–5: (1) agent disconnects and the harness waits for `IDLE` with the apply engine running; (2) ≥3 raw cold starts (fresh connection + `SELECT 1` on suspended compute, from AWS); (3) end-to-end: a probe written while suspended, polled only after the commit; (4) scale up/down from the timeline in the steady and burst windows; (5) N/A if it never suspends. If it never suspends with the apply engine running (D3: each RTM batch boundary reconnects), the apply path is stopped so (2) can still be measured; this is labelled, and (3) is recorded as an explicit n/a with the reason, without a second `max_idle_wait_s` wait | `coldstart.suspendability`, `raw_cold_start_ms[]`, `e2e_cold_start[]`, `e2e{status: measured \| n/a, latency_ms \| reason}`, `scale_up_down` |

**Quiesce, then reconcile** after every profile. The workload has already stopped. The probe agents are then
told `probing: false` and must acknowledge it: the agent switches probing off under its write lock, so once the
acknowledged control sequence is seen, no new probe write can start. In-flight probes then drain for up to
`probe.drain_timeout_s`; any still pending are recorded as `timeout` (`profiles[].quiesce` has `drained_s`,
`pending_at_stop`, `expired`). So **nothing writes to the source while the reconciler waits**, and every probe
belongs to the profile that issued it. The reconciler waits until the cheap fingerprint (row count +
`sum(op_seq|version)`) matches, or stops moving, or `settle_timeout_s` passes, then compares per-row MD5 over a
canonical string:

* values joined with U+001F; NULL → `n`, otherwise `v` + text
* integers as digits; decimals as `CAST(x AS decimal(38,2))`
* datetimes `YYYY-MM-DD HH:MM:SS.ffffff`, rounded to `timestamp_precision` on both sides
* strings (varchar and nvarchar) hashed as UTF-8: SQL Server uses
  `HASHBYTES('MD5', CAST(… COLLATE Latin1_General_100_BIN2_UTF8 AS varchar(max)))`, Postgres uses
  `md5(convert_to(…, 'UTF8'))`

Mismatches are reported as missing, extra and different, with the differing columns for a sample. Columns only on
one side (e.g. `loyalty_tier` that an engine did not propagate) are reported separately, and rows are compared
over the common columns.

* **Row facts and pre-existing rows.** For up to 100 mismatched rows per kind and table, the reconciler records
  `tables[].rows[]`: the row's `run_id` (probe), its last write on each side (`source_last_write_utc` /
  `target_last_write_utc`: probe `db_commit_utc`, orders `updated_utc`) and `written_by_run`. A row this run
  never wrote is **pre-existing**: a probe row with another `run_id`, or an orders row below the workload's
  touch floor (the lower of its first new id and the lowest id in its initial live set; logged as `touch_floor`
  in workload.log's `init` line). `correctness.pre_existing` / `new` split the counts, and notes.md says
  `clean except N pre-existing row(s)`. In G1, D4's three leftover smoke rows (`db_commit_utc` truncated to µs by
  D4) were reported as MISMATCH in every profile; they're pre-existing now.
* **When settling stops.** At once when the compare is clean (`stop_reason: clean`) or every remaining mismatch is
  pre-existing (`pre_existing_only`); both are `settled: true`. A member whose mismatch set and target fingerprint
  stay the same for `reconcile.stable_mismatch_s` (300 s; 0 = off) stops with `stop_reason: stable_mismatch`,
  `settled: false` and `unsettled{reason, new, sample}`, instead of holding the whole group for
  `settle_timeout_s` (G1: 905–918 s per profile for D4). `timeout` is the last resort.
  * **Why 300 s:** the cut-off must be longer than the longest apply stall, because a target that is still
    catching up looks unchanged during a stall. In G1, D4's driver stopped for up to 133 s at a time (full GC on
    the m6i.large driver). Set it per arch: raise it for a pipeline that stalls longer.
  * **Older records:** `sqllb-bench summarize` derives `settled` / `stop_reason` / `unsettled` the same way for a
    reconcile record written before `stop_reason` existed (`settle_basis: post-hoc`; `settle_s` stays as
    recorded). So G1's D4 profiles read `settled: true`, `pre_existing_only`, after their 905 s waits.
* **`outage.data_lost`** comes only from rows written in the outage window (outage start to restore command done)
  that never arrived: this member's window probes that timed out and are still missing or different in the
  profile's final reconcile, plus new (not pre-existing) mismatched rows whose last write is in the window or
  can't be dated (a lost delete has no source row). Pre-existing rows and rows last written after the window
  don't count. `data_lost_basis` has the window and every count.

**Cost** (`sqllb-bench cost --arch <id> --config … --run <run_id>` re-collects later; billing lags by hours):

* **Databricks**: `system.billing.usage` × `list_prices` on sku + cloud + unit within the price window
  (`pricing.effective_list.default`). Limited to this workspace (the table is account-wide), to rows tagged
  `project`/`architecture`, or to the arch's Lakebase project (`billing_origin_product='LAKEBASE'`,
  `usage_metadata.project_id`), plus any `cost.databricks_filters`. Hourly rows are prorated to the window. The
  query runs on the existing *Serverless Starter Warehouse*.
* **AWS**: Cost Explorer filtered by `project=sqllb-bench` + `architecture=<id>` (HOURLY if enabled, else DAILY
  prorated). When there's no data yet, it falls back to `cost.aws_resources` price × hours × share, and the method
  is labelled `estimate`.
* **Normalization**:
  * `per_hour_idle_usd` = always-on AWS $/h + non-Lakebase Databricks $/h + Lakebase idle $/h (0 if the compute
    suspended, else min CU × CU price)
  * `per_month_steady_usd` = the steady-state hourly rate × 730
  * `per_million_changes_usd` = window total ÷ changes × 10⁶. Changes = every workload row plus every committed probe
    write of every agent (`summary.changes`, `changes_breakdown`), counted whether or not the probe became visible.
    Warm-up writes are not counted (`changes_breakdown.warmup_probe_writes_excluded`).
* **Workspace id:** `cost.workspace_id` (default `7474653045314606`) is what `system.billing.usage.workspace_id`
  holds for this workspace. Verified 2026-12-23 by a read-only query: this workspace's Starter Warehouse usage
  rows carry it, while `WorkspaceClient.get_workspace_id()` returns `7474646471015793`, which has no billing rows
  at all. When the window returns zero billing rows, a diagnostic query adds `cost.diagnostics` (latest billed
  hour for the workspace, rows in the window, workspaces carrying the `project` tag) and a `cost.warnings` entry:
  "not fully billed yet" (billing lags ~2–3 h; re-run `sqllb-bench cost --run <run_id>`), "none matched" (check the
  tags and the Lakebase project), or "no rows at all" (check `cost.workspace_id`)

## 4. Arch config (`<state>/archs/<ARCH>/harness.yaml`, template `templates/harness.example.yaml`)

One YAML per architecture, with a copy committed to the arch's PR. Validate it with
`<state>/tools/validate-harness-config.sh <file>` (wraps `sqllb-bench validate-config`). The full field reference
is in `<state>/tools/harness-config-schema.md`, generated by `sqllb-bench config-schema`; JSON Schema with
`--format json`. **Unknown keys are errors**; notes go in `caveats:`. Credentials are **references**
(`{value}` literal, `{env}` process env or main-checkout `.env`, `{secret, key}` AWS Secrets Manager), resolved in
that order, so one ref works on the Mac (.env) and in ECS (Secrets Manager).

| Key | Meaning |
|---|---|
| `arch`, `capture` | lowercase id; `cdc` → source DB `bench_cdc`, `ct` → `bench_ct` |
| `capture_agent` | `cdc_capture_job` (default for cdc), `change_tracking` (ct), `log_reader_agent` (X3: replication inside its run window; no pollinginterval experiment) |
| `variants` | ordered `name → {pollinginterval_s, env, commands, reset_commands, description}`; default `pi5`/`pi1` for the CDC capture job, else `default` |
| `group` | `{name, members, shared}`: archs measured together on one capture (G1 = D3, D4, X1 + `CAPTURE-MSK`) |
| `pre_run` / `post_run` | hooks before `start` / after `stop` (post also on failure): `[args]` for control.sh or `{exec: [...]}` |
| `metrics.cloudwatch[]` | `{namespace, name, dimensions, stat, period_s, label}` summarised per profile into `profiles[].metrics` and `metrics.csv` (dimension values may use `${VAR}` from the variant env) |
| `caveats` | plain-language list, copied into `summary.json` |
| `source.host/port` | SQL Server as seen by the ECS agent (`172.28.0.10:1433`) |
| `source.local_host/local_port` | SQL Server as seen by the Mac (workload, reconcile, polling interval, capture state) |
| `source.user/password` | writer login refs (default `bench_writer`, `MSSQL_BENCH_WRITER_PASSWORD` / `sqllb-bench/sqlserver/bench-writer#password`) |
| `source.admin_user/admin_password` | `sp_cdc_change_job`, capture-state reads, the schema-change hook (default `sa` / `MSSQL_SA_PASSWORD`) |
| `target.kind` | `lakebase` (default) or `postgres` (plain PG; integration test) |
| `target.lakebase_project/branch/endpoint` | `sqllb-<id>` / `production` / `primary`; host resolved from the API if `target.host` is null |
| `target.schema/probe_table/orders_table` | real target names (synced-table archs put their UC-derived names here) |
| `target.user/password` | reader refs (default: the `bench_probe` role from `sqllb-bench/lakebase/<id>`) |
| `control.script` | default `<state>/archs/<ARCH>/control.sh` |
| `control.outage_start/outage_end` | control.sh args that cut/restore the apply path (default `stop`/`start`) |
| `control.schema_change_hook/schema_revert_hook` | arch-specific steps after the harness's own hook / restore |
| `probe.*` | rate (1/s), op cycle (`IUD`), poll interval (10 ms), timeouts, RTT interval |
| `warmup` | `{enabled: true, rows: 3, interval_s: 5, timeout_s: 600}`: probe rows written and waited for before the first measured profile of each variant; `enabled: false` turns it off |
| `workload.*` | tick (50 ms → one txn per DB per tick), RNG seed, unicode notes |
| `profiles.*` | durations / rates / sizes per profile (defaults = contract minimums) |
| `reconcile.*` | settle timeout, poll, `stable_mismatch_s` (300: stop settling a member whose mismatch set doesn't change; keep it above the arch's longest apply stall), timestamp precision |
| `pre_profile_warmup` | `{enabled: true, rows: 1, timeout_s: 600, skip_profiles: []}`: warm an `IDLE` Lakebase compute before each profile (never coldstart) |
| `run_estimate` | `{profiles_s: {}, start_s: 600, variant_setup_s: 600, per_profile_overhead_s: 240, collect_s: 300, teardown_s: 900, margin_s: 1800}`: the SSO guard's run-duration estimate and margin (lead member's in a group) |
| `cost.*` | warehouse id, estimate prices, extra billing filters, AWS resources for the estimate |
| `runner.kind` | `ecs` (default) or `local` |
| `cloudflare.script/timeout_s` | Free-plan preflight script (default `<state>/tools/cloudflare/status.sh`) and its timeout (60 s); a group run uses the lead member's |

`templates/control.sh` is the template for arch tasks: `start|stop|status` (required) and
`outage-start|outage-end|schema-change` (optional).

## 5. Result format (`<state>/results/<ARCH>/<run_id>/`, contract §6)

| File | Content |
|---|---|
| `summary.json` | `arch, run_id, started_utc, ended_utc, capture, pollinginterval_s` (value in effect), `lakebase_project, harness_version` (git SHA), `rtt_ms{p50,p95,p99}`, `host` (Mac + Docker), `profiles[]`, `cost{window_hours, databricks_usd, aws_usd, method, per_hour_idle_usd, per_million_changes_usd, per_month_steady_usd}`. Also `status`, `variant`, `variant_spec`, `group`, `capture_agent`, `captured_by`, `capture_state` (start) and `capture_state_end`, `profiles_skipped`, `caveats`, `preflight` (incl. `preflight.cloudflare`), `cloudflare_end`, `lakebase_config`, `changes`, `changes_breakdown`, `warmup{rows, first_visible_ms, max_visible_ms, enabled, complete, rows_requested, interval_s, timeout_s, started_utc, ended_utc, elapsed_s, write_attempts_failed, probes[]}` (`{enabled: false}` when off) |
| `profiles[]` entries | `name, n, latency_ms{p50,p95,p99,max}, throughput_rows_s, correctness{source_rows, target_rows, missing, extra, different, settled, settle_s, stop_reason, clean, pre_existing, new, pre_existing_sample, unsettled, settle_basis, tables[]{…, rows[]}}, notes`, `latency_by_op`, `timeouts`, `cu{cu_min, cu_max, states, suspended_s}`, `pre_profile_state`, plus the profile-specific fields above |
| derived / bookkeeping | `preflight.aws_session` (SSO guard), `latencies_csv{rows, duplicate_rows_dropped}`, `derived{via: run \| summarize \| "run (after failure)", harness_version}`, `notes_extra` (notes.md lines beyond the generated ones, kept by `summarize`) |
| `latencies.csv` | `probe_id, profile, op, commit_est_utc, visible_utc, latency_ms` (contract columns first), then `op_seq, send_utc, ack_utc, db_commit_utc, write_rtt_ms, detect_poll_ms, status, cold, warmup` (`warmup=1`: a warm-up probe, profile `warmup`, never in a stat) |
| `rtt.csv` | `ts_utc, rtt_ms, ok, phase, error` |
| `cu_timeline.csv` | `ts_utc, current_state` (ACTIVE / IDLE = suspended / INIT / DEGRADED), `pending_state, min_cu, max_cu, suspend_timeout_s, last_active_time, cu_fields, error` |
| `workload.log` | per-second achieved rate, `phase-end` lines with `rate_accuracy_pct`, burst/delete/schema events |
| `notes.md` | anomalies and caveats in plain language |
| `cloudflare_plan.json`, `cloudflare_plan_end.json` | `status.sh plan --json` stdout at the preflight and at the end of the run, verbatim; a harness record (`ok: null`, `harness_verdict: unverified`, why) when there was no usable report (absent with `--skip-cloudflare-check`) |
| also | `events.csv` (connection errors/reconnects), `agent_status.json`, `agent_commands.json`, `cost_detail.json`, `metrics.csv` (CloudWatch), `run.log`, `FAILED.md` on failure |

Latency stats include `status=ok` probes only. Timeouts and write errors are counted separately. Percentiles use
linear interpolation (numpy's default).

**Lakebase CU caveat:** the API exposes compute state and the configured CU limits, but no instantaneous CU. So
`cu_min`/`cu_max` are the configured limits, any CU-like status field is kept verbatim in `cu_fields`, and
CU-hours (billed as DBU) come from `system.billing.usage`.

## 6. Other commands

| Command | Purpose |
|---|---|
| `sqllb-bench set-polling-interval <s>` | `sys.sp_cdc_change_job` on `bench_cdc`, restarts the capture job (waits until it is running again), prints before/after; refuses while a run marker or a `*_WINDOW` exists |
| `sqllb-bench summarize <run_dir> [--json]` | regenerate `summary.json` and `notes.md` from the dir's raw files (`latencies.csv`, `events.csv`, `cu_timeline.csv`, `rtt.csv`, `workload.log`) and the run's own records in `summary.json`, with the same code as a live run (`report.py`); idempotent. In a group it also reads the other members' `latencies.csv` of the same sub-run (sibling dirs) to tell this run's probe rows from older ones. Records written before row facts existed get post-hoc facts from the PK samples. Exact duplicate latency rows are dropped (agents before this fix recorded the e2e cold-start probe twice). Refuses a dir of the run that holds `RUN_IN_PROGRESS` |
| `sqllb-bench validate-config <file>...` | load harness.yaml with the run's own loader; OK + warnings or every error (`--json`) |
| `sqllb-bench config-schema [--format md\|json]` | field reference / JSON Schema generated from the models |
| `sqllb-bench capture-state` | read-only: who captures `bench_cdc` now (CDC job vs Log Reader Agent), capture instances, CT, and the gate verdict |
| `sqllb-bench schema-restore --source cdc\|ct --yes` | undo an unfinished profile-7 change (disable `dbo_orders_v2`, DROP COLUMN, verify) if a teardown could not; refuses while a run marker or a `*_WINDOW` exists |
| `sqllb-bench lakebase create --arch <id> [--suffix s]` | project `sqllb-<id>[-s]` (2–16 CU, scale-to-zero, 300 s), native login, enforced and read back; bench schema + tables; roles `bench_apply` (owns the schema) and `bench_probe` (read-only); passwords to Secrets Manager `sqllb-bench/lakebase/<id>` and the main `.env` (`LAKEBASE_<ID>_*`), never printed |
| `sqllb-bench lakebase delete --project … [--purge] --yes` | soft delete keeps the id reserved for 7 days; `--purge` frees it now |
| `sqllb-bench lakebase status|timeline --project …` | endpoint check / CU-state timeline to CSV |
| `sqllb-bench agent --session-uri …` | the ECS entrypoint |
| `sqllb-bench smoke` / `ecs-smoke` | TCP + optional `SELECT 1` to SQL Server, locally or as a one-off ECS task through the Mesh route |
| `sqllb-bench rtt`, `workload`, `reconcile` | standalone tools (the workload refuses to run while another run's marker exists) |

## 7. Deploy (stack `infra/stacks/harness`)

```sh
cd infra/stacks/harness && export TF_VAR_owner=alex.feng@databricks.com
terraform init && terraform apply
terraform output -json > <state>/outputs/harness.json
harness/scripts/deploy.sh            # build linux/arm64 → ECR :<sha>/:latest, re-apply to pin the task def BY DIGEST
uv run --directory harness sqllb-bench ecs-smoke
```

See `infra/stacks/harness/README.md`. Nothing runs between runs; the task exists only during a run.

## 8. Tests and gates

```sh
export UV_FROZEN=1                 # never re-resolve (see "Package index"); no mirror needed
uv run ruff check . && uv run ruff format --check . && uv run mypy      # lint, format, strict types
uv run pytest tests/unit           # logic + a real probe agent against fake DB drivers (no Docker, no network)
uv run pytest tests/integration    # throwaway SQL Server 2022 (Agent, CDC, CT) + postgres:16, compose project
                                   # sqllb-harness-test on 127.0.0.1:14339/15439; torn down afterwards
uv run pytest -m live tests/live -s  # creates and purges the throwaway Lakebase project sqllb-harness-test:
                                     #  - manager: create/enforce/roles/secrets/timeline/suspend/delete
                                     #  - ECS: RunTask + S3 session + task-role secrets, Lakebase watch and raw
                                     #    cold start measured from AWS (probing off: no writes to SQL Server)
```

The integration test uses a tiny local "apply engine" that mirrors source to target and can be paused through a
flag file. It covers:
- probes and RTT, including a forced reconnect;
- cross-engine hash equality: NULL, empty string, unicode, decimals and 7-digit `datetime2`;
- matched and mismatched reconcile;
- `set-polling-interval` against a real CDC capture job;
- a short end-to-end **group run**: two members on two targets, one shim propagating new columns and one not, a
  shared component, pre/post hooks and all eight profiles. It includes the real `dbo_orders_v2` hook and its
  verified restore.
