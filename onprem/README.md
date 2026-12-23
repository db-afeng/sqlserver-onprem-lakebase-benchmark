# "On-prem" SQL Server on the Mac

The simulated on-prem source for the benchmark (docs/01 §0 decision 2, §1). It runs as Docker compose project **`sqllb-onprem`** (`onprem/compose.yaml`):

| Container | Image | Address | Notes |
|---|---|---|---|
| `sqllb-sqlserver` | `mcr.microsoft.com/mssql/server:2022-latest@sha256:aa8b3d8c…` (CU28, linux/amd64, under Rosetta) | `172.28.0.10:1433`, plus `127.0.0.1:1433` on the Mac | Developer edition, `MSSQL_AGENT_ENABLED=true`, 4 GB memory cap, named volume `sqllb-onprem-mssql-data` |
| `sqllb-cloudflared` | `cloudflare/cloudflared:2026.12.2@sha256:1984c699…` | `172.28.0.20` | Remote-managed tunnel `onprem-sqlserver` (token as a compose secret), `--protocol http2` |

Both images are pinned to the digests of the images the containers were started from, so a rebuild gets the same bytes. **The first `scripts/onprem.sh up` after the pin went in (2026-12-23) recreates both containers once**: compose sees a changed image reference, though the image is identical. Data stays in the named volume, but SQL Server and the tunnel are down for a minute or two, so do it outside any run window (no `RUN_IN_PROGRESS`). To upgrade, change tag and digest together.

The network `sqllb-onprem` is a bridge on `172.28.0.0/24` (gateway `.1`). Both containers use `restart: unless-stopped`. Nothing is bind-mounted from a worktree.

**Secrets.** `scripts/onprem.sh` reads `MSSQL_SA_PASSWORD`, `MSSQL_BENCH_READER_PASSWORD`, `MSSQL_BENCH_WRITER_PASSWORD` and `CLOUDFLARE_TUNNEL_TOKEN` from the **main checkout's `.env`** at runtime. It finds the main checkout through `git rev-parse --git-common-dir`, so it works from any worktree; `ENV_FILE` overrides the path. On the first `up` it generates any missing password and appends it to `.env` without printing it. Passwords reach `sqlcmd` through environment variables (`docker exec -e NAME`), so they never appear on argv. The tunnel token arrives as a compose secret, so it isn't in the container's `docker inspect` environment. `MSSQL_SA_PASSWORD` is in the SQL Server container's environment because the image requires it. That copy never leaves the Mac.

## Control

```sh
scripts/onprem.sh up                 # preflight, start, init/repair DBs (idempotent), caffeinate on, write outputs/onprem.json
scripts/onprem.sh preflight          # exit 1 if a native macOS cloudflared is attached or installed (launchd), >1 connector,
                                     # or the Cloudflare account fails the Free-plan check (status.sh plan --pre-start)
scripts/onprem.sh status             # containers, version, Agent, CDC/CT state, capture job, tunnel connectors, keep-awake
scripts/onprem.sh down               # stop + remove containers (the named volume and data stay), caffeinate off
scripts/onprem.sh init               # re-run onprem/sql/*.sql (safe at any time)
scripts/onprem.sh pollinginterval 1  # set the bench_cdc capture job pollinginterval (s) and restart the job
scripts/onprem.sh proof [N]          # write N rows (default 1000) to both DBs, check CDC + CHANGETABLE, then delete them
scripts/onprem.sh secrets            # mirror bench_reader / bench_writer creds to AWS Secrets Manager
scripts/onprem.sh record             # refresh <state>/outputs/onprem.json
scripts/onprem.sh sql bench_cdc < f.sql   # run T-SQL as sa
scripts/onprem.sh logbackup          # BACKUP LOG bench_cdc (see "Transaction log" below)
scripts/onprem.sh reset --yes        # DROP bench_cdc + bench_ct and re-init (refuses while RUN_IN_PROGRESS exists)
```

To wipe everything, including the data volume: `scripts/onprem.sh down && docker volume rm sqllb-onprem-mssql-data`.

### Keep-awake

`up` starts `caffeinate -dimsu` in its own session, so it outlives the shell. The flags stop display, idle, disk and system sleep and declare the user active. It keeps the Mac, Docker Desktop, SQL Server and the tunnel up between sessions. The PID is in `<state>/onprem/caffeinate.pid` and in `outputs/onprem.json` under `keepawake.pid`. Control it with `scripts/onprem.sh keepawake {on|off|status}`. `down` stops it. System sleep is only prevented on AC power, so keep the Mac plugged in, and don't close the lid unless an external display is attached.

## Databases (docs/02 §3)

Both databases have `dbo.probe` and `dbo.orders` with the contract columns and PKs (`onprem/sql/20-tables.sql`).

| DB | Capture | Settings |
|---|---|---|
| `bench_cdc` | CDC on the DB and both tables (capture instances `dbo_probe` and `dbo_orders`, gating role `cdc_reader`, `supports_net_changes=1`) | FULL recovery plus a full backup in `/var/opt/mssql/backup` (DMS prerequisite). Capture job `cdc.bench_cdc_capture` runs continuously with `pollinginterval` **5 s** initially, `maxtrans` 500, `maxscans` 10 |
| `bench_ct` | Change Tracking on the DB (retention 2 days, auto cleanup on) and on both tables (`TRACK_COLUMNS_UPDATED=ON`) | SIMPLE recovery, `ALLOW_SNAPSHOT_ISOLATION ON` |

Init scripts run in order from `onprem/sql/`. They only create what's missing and never drop data:
`00-server.sql` (logins and server/master/msdb grants), `10-databases.sql`, `20-tables.sql` (once per DB), `30-cdc.sql`, `31-ct.sql`, `40-grants.sql`, then `35-capture-job.sql`, which keeps the current pollinginterval.

**Re-init** after any change to the scripts: `scripts/onprem.sh init`. **Start from scratch:** `scripts/onprem.sh reset --yes`.

**Change the CDC polling interval** (default run 5 s, tuned run 1 s):
```sh
scripts/onprem.sh pollinginterval 1   # sys.sp_cdc_change_job @pollinginterval=1, then stops and starts the capture job
scripts/onprem.sh pollinginterval 5
scripts/onprem.sh status              # "capture job: pollinginterval=..s ... running=1": record this value with every result
```

**Transaction log.** `bench_cdc` uses FULL recovery for DMS, so its log only truncates after a log backup, and only once the CDC capture job has harvested the changes. After heavy profiles, run `scripts/onprem.sh logbackup`. It keeps two days of `.trn` files in the volume, which DMS can read if it falls behind the active log. `bench_ct` uses SIMPLE recovery and needs nothing.

## Logins and grants

Both logins use SQL authentication with `CHECK_POLICY=ON`. Passwords are in `.env` and in Secrets Manager under `sqllb-bench/sqlserver/bench-reader` and `sqllb-bench/sqlserver/bench-writer` (JSON: `username`, `password`, `host`, `port`, `dbname_cdc`, `dbname_ct`, `jdbc_options`). SQL Server uses its self-signed certificate, so clients need `encrypt=true;trustServerCertificate=true`.

### `bench_reader`: every capture tool (Debezium, AWS DMS, Lakeflow Connect)

| Scope | Grant | Needed by |
|---|---|---|
| server | `VIEW SERVER STATE` | Debezium's default Agent-status check; DMS ongoing replication; LFC CT (commit times from `sys.dm_tran_commit_table`) |
| server | `VIEW ANY DEFINITION` | DMS ongoing replication (non-sysadmin) |
| server | `VIEW ANY DATABASE` | LFC |
| master | `SELECT` on `sys.databases, schemas, tables, columns, key_constraints, foreign_keys, check_constraints, default_constraints, change_tracking_tables, change_tracking_databases, objects, views, triggers`; `EXECUTE` on `sp_tables, sp_columns_100, sp_pkeys, sp_statistics_100` | LFC metadata discovery. SQL Server only allows the `sp_*` grants in master (Msg 4629 in a user DB) |
| master | `SELECT` on `sys.fn_dblog`; `EXECUTE` on `sp_repldone, sp_replincrementlsn, sp_addpublication, sp_addarticle, sp_articlefilter` | DMS non-sysadmin, standalone server |
| msdb | `SELECT` on `dbo.backupset, backupmediafamily, backupfile` | DMS (finding log backups) |
| bench_cdc | `SELECT` on schemas `dbo` and `cdc`, member of `cdc_reader`, `VIEW DATABASE STATE`, `VIEW DEFINITION` | Debezium (snapshot and streaming from the change tables). This set alone is enough for Debezium |
| bench_cdc | member of **`db_owner`** | DMS. Its docs require db_owner on the source DB for every non-sysadmin setup. This is the broadest grant. If X3 isn't run, revoke it with `ALTER ROLE db_owner DROP MEMBER bench_reader` |
| bench_ct | `VIEW DATABASE STATE`, `SELECT` on schema `dbo`, `VIEW CHANGE TRACKING` on schema `dbo`, `SELECT` on `sys.indexes, index_columns, columns, tables, fulltext_index_columns, fulltext_indexes` | LFC change tracking (`CHANGETABLE()` needs `VIEW CHANGE TRACKING`) |

Left to the architecture tasks, because each is tool-specific server setup rather than a grant:
- **X3 (DMS):** the non-sysadmin wrapper objects from the DMS docs ("Setting up ongoing replication on a standalone SQL Server: Without sysadmin role"): the `master.awsdms` schema, the `split_partition_list` / `rtm_dump_dblog` / `rtm_position_1st_timestamp` modules signed by certificates whose logins are in sysadmin, and the endpoint setting `enableNonSysadminWrapper=true`. The DMS docs also describe a distributor plus `sp_replicationdboption ... publish` for PK tables that use MS-Replication. These tables use MS-CDC, so check which one DMS 3.6 actually needs before configuring a distributor. The other documented route is a sysadmin endpoint user.
- **D2 (LFC):** the Databricks `utility_script.sql` (DDL-support objects), then `EXEC dbo.lakeflowSetupChangeTracking @Tables='dbo.orders,dbo.probe', @User='bench_reader', @Retention='2 DAYS'` in `bench_ct`.

### `bench_writer`: probe harness and workload generator

`SELECT, INSERT, UPDATE, DELETE` on `dbo.probe` and `dbo.orders` in both DBs, plus `ALTER` on `dbo.orders` for the schema-change profile (`ADD loyalty_tier`). No server-level permissions. On `bench_cdc`, a new column isn't captured until a new capture instance exists (`sp_cdc_enable_table` with a new `@capture_instance`). That needs db_owner, so the schema-change profile must run that step as `sa` or `bench_reader`.

## Capture proof under Rosetta

`scripts/onprem.sh proof 1000` writes 1,000 `orders` rows and 10 `probe` rows as `bench_writer` to each DB. It confirms them as `bench_reader` in `cdc.dbo_orders_CT` / `cdc.dbo_probe_CT` and in `CHANGETABLE(CHANGES ...)`, deletes the rows, and confirms the deletes the same way. It writes `<state>/outputs/onprem-capture-proof.json`. At pollinginterval 5 s on 2026-12-23, all 1,000 inserts were in the change table 1.4 to 3.2 s after commit, and the deletes after about 4 s.

## Notes
- **Rosetta, not QEMU.** Docker Desktop registers both handlers. `outputs/onprem.json` records the interpreter of the running `sqlservr` process (`/run/rosetta/rosetta`). If emulation becomes unstable, docs/01 §1 names an x86 EC2 "on-prem" VM as the fallback.
- **cloudflared protocol.** QUIC (UDP 7844) times out through Docker Desktop's NAT, so the container uses HTTP/2 to the edge. HTTP/2 carries private-network TCP, which is all TDS needs. UDP and ICMP over the tunnel would need QUIC.
- **One connector only.** The Docker `cloudflared` must be the tunnel's only connector. A native macOS `cloudflared` can't reach `172.28.0.10` (Docker Desktop doesn't route bridge IPs to the host), so flows Cloudflare sends to it fail. `scripts/cloudflare/status.sh connectors` exits 1 unless exactly one `linux_*` connector is attached, or if a `darwin_*` connector is attached or a cloudflared launchd plist exists. `scripts/onprem.sh up` runs the same check first (`--pre-start`, which also accepts no connector while the container is down) and refuses to start (docs/02 §8). It then runs the Free-plan check (`status.sh plan --pre-start`; `scripts/cloudflare/README.md`, "Staying on the Free plan"). Uninstall steps: `scripts/cloudflare/README.md`, section C.
- **Tests.** `scripts/tests/run.sh` runs hermetic tests (fake `.env`, fake `aws`/`curl`/`docker`, no real secrets or services) for the native-connector guard, for "no secret on any argv", and for `peering-check.sh --fix`.
