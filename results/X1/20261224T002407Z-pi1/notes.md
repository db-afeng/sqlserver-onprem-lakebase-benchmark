# Notes: X1 run 20261224T002407Z-pi1

- Status: **failed**. Capture `cdc`, pollinginterval in effect: 1 s. Probe runner: ecs.
- Tunnel RTT (harness to SQL Server `SELECT 1`): p50 166.46 ms, p95 178.212 ms, p99 194.092 ms. Latencies below include this path.
- Commit time is the midpoint of send and commit-ack on the probe agent's clock; `db_commit_utc` (SQL Server `SYSUTCDATETIME()`, Docker VM clock) is kept in latencies.csv as a cross-check, so a constant offset there means clock skew, not latency.
- Lakebase exposes compute state and configured CU limits, but not an instantaneous CU value, so `cu_min`/`cu_max` are the configured autoscaling limits; CU-hours come from system.billing.usage.
- Warm-up (first change after start, before profile 1): 3 of 3 row(s) visible; first after 6003.296 ms, max 6003.296 ms. Warm-up probes are flagged `warmup=1` in latencies.csv and excluded from every stat and from `changes`.
- **idle**: n=603, p50 1716.537 ms, p95 2356.346 ms, max 2947.608 ms; reconcile clean. 1 probe/s for 600s, no workload
- **steady**: n=1206, p50 2087.74 ms, p95 2846.827 ms, max 3386.994 ms; reconcile clean. mixed I/U/D 60/30/10
- **burst**: n=80, p50 2066.795 ms, p95 10049.868 ms, max 12214.158 ms; reconcile clean. 50000 rows in one transaction per DB
- **hot_row**: n=303, p50 2132.051 ms, p95 2818.542 ms, max 3893.836 ms; reconcile clean. 200 updates/s over 10 rows; final-state correctness is the key result
- **deletes**: n=39, p50 2455.948 ms, p95 9188.218 ms, max 11093.978 ms; reconcile clean. 10000 deletes in 10 transactions
- This variant run FAILED at stage profile:outage (X1 outage-start: AWS SSO token expired, refresh failed). Profiles outage, coldstart and schema_change were not measured here.
- This variant run failed at stage profile:outage (2026-12-24T06:33:38Z): X1 control.sh outage-start could not call AWS because the AWS SSO session expired (refresh failed) mid-run. The harness skips its post-processing on failure, so the profile latency stats were regenerated afterwards from this directory's latencies.csv, rtt.csv and cu_timeline.csv with the harness's own functions (sqllb_bench.results.latency_stats, rtt.rtt_summary_from_csv, lakebase.window_stats; same percentile rule as the completed pi5 run).
- The missing pi1 profiles were measured in run 20261224T071225Z-pi1.
- Cost was not collected for this run (the failure happened before the cost stage).
- workload.log is the shared group workload log, copied from the lead member's (D3) directory after the failure (the harness's collect:results step does this copy and was skipped).
