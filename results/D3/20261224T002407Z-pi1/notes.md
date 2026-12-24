# Notes: D3 run 20261224T002407Z-pi1

- Status: **failed**. Capture `cdc`, pollinginterval in effect: 1 s. Probe runner: ecs.
- Tunnel RTT (harness to SQL Server `SELECT 1`): p50 166.627 ms, p95 178.877 ms, p99 192.622 ms. Latencies below include this path.
- Commit time is the midpoint of send and commit-ack on the probe agent's clock; `db_commit_utc` (SQL Server `SYSUTCDATETIME()`, Docker VM clock) is kept in latencies.csv as a cross-check, so a constant offset there means clock skew, not latency.
- Lakebase exposes compute state and configured CU limits, but not an instantaneous CU value, so `cu_min`/`cu_max` are the configured autoscaling limits; CU-hours come from system.billing.usage.
- Warm-up (first change after start, before profile 1): 3 of 3 row(s) visible; first after 1900.847 ms, max 1900.847 ms. Warm-up probes are flagged `warmup=1` in latencies.csv and excluded from every stat and from `changes`.
- **idle**: n=603, p50 1536.98 ms, p95 2212.476 ms, max 2779.686 ms; reconcile clean. 1 probe/s for 600s, no workload
- **steady**: n=1205, p50 1989.257 ms, p95 2707.231 ms, max 3258.546 ms; reconcile clean. mixed I/U/D 60/30/10
- **burst**: n=79, p50 1940.874 ms, p95 8289.388 ms, max 12178.803 ms; reconcile clean. 50000 rows in one transaction per DB
- **hot_row**: n=303, p50 2016.535 ms, p95 2715.984 ms, max 3067.807 ms; reconcile clean. 200 updates/s over 10 rows; final-state correctness is the key result
- **deletes**: n=39, p50 2039.787 ms, p95 2532.241 ms, max 3495.438 ms; reconcile clean. 10000 deletes in 10 transactions
- This variant run FAILED at stage profile:outage (X1 outage-start: AWS SSO token expired, refresh failed). Profiles outage, coldstart and schema_change were not measured here.
- This variant run failed at stage profile:outage (2026-12-24T06:33:38Z): X1 control.sh outage-start could not call AWS because the AWS SSO session expired (refresh failed) mid-run. The harness skips its post-processing on failure, so the profile latency stats were regenerated afterwards from this directory's latencies.csv, rtt.csv and cu_timeline.csv with the harness's own functions (sqllb_bench.results.latency_stats, rtt.rtt_summary_from_csv, lakebase.window_stats; same percentile rule as the completed pi5 run).
- The missing pi1 profiles were measured in run 20261224T071225Z-pi1.
- Cost was not collected for this run (the failure happened before the cost stage).
