# Notes: D4 run 20261224T002407Z-pi5

- Status: **complete**. Capture `cdc`, pollinginterval in effect: 5 s. Probe runner: ecs.
- Tunnel RTT (harness to SQL Server `SELECT 1`): p50 166.811 ms, p95 178.357 ms, p99 197.698 ms. Latencies below include this path.
- Commit time is the midpoint of send and commit-ack on the probe agent's clock; `db_commit_utc` (SQL Server `SYSUTCDATETIME()`, Docker VM clock) is kept in latencies.csv as a cross-check, so a constant offset there means clock skew, not latency.
- Lakebase exposes compute state and configured CU limits, but not an instantaneous CU value, so `cu_min`/`cu_max` are the configured autoscaling limits; CU-hours come from system.billing.usage.
- Warm-up (first change after start, before profile 1): 3 of 3 row(s) visible; first after 5953.326 ms, max 8130.448 ms. Warm-up probes are flagged `warmup=1` in latencies.csv and excluded from every stat and from `changes`.
- **idle**: n=602, p50 5744.569 ms, p95 15701.309 ms, max 33880.546 ms; reconcile MISMATCH (missing 0, extra 0, different 3). 1 probe/s for 600s, no workload
- **steady**: n=1205, p50 9379.62 ms, p95 75777.537 ms, max 101174.387 ms; reconcile MISMATCH (missing 0, extra 0, different 3). mixed I/U/D 60/30/10
- **burst**: n=75, p50 11973.894 ms, p95 34153.476 ms, max 36562.853 ms; reconcile MISMATCH (missing 0, extra 0, different 3). 50000 rows in one transaction per DB
- **hot_row**: n=303, p50 7277.018 ms, p95 67997.893 ms, max 78833.644 ms; reconcile MISMATCH (missing 0, extra 0, different 3). 200 updates/s over 10 rows; final-state correctness is the key result
- **deletes**: n=101, p50 41306.339 ms, p95 76306.325 ms, max 81300.403 ms; reconcile MISMATCH (missing 0, extra 0, different 3). 10000 deletes in 10 transactions
- **outage**: n=1027, p50 134309.133 ms, p95 596009.336 ms, max 647309.449 ms; reconcile MISMATCH (missing 0, extra 0, different 3). apply path cut for 600s under 100 rows/s; catch-up = last pre-restore probe visible minus restore time
- **coldstart**: n=2, p50 8406.212 ms, p95 8406.212 ms, max 8406.212 ms; reconcile MISMATCH (missing 0, extra 0, different 3). suspended after 303.2s; raw cold start ms [1148.41, 1166.479, 1231.587]; e2e latency ms [8406.212]
- Cost method: estimate: databricks=system.billing(prorated hourly rows); aws=estimate(price x resource-hours). Billing data lags by hours; re-run `sqllb-bench cost --arch D4 --run 20261224T002407Z-pi5` later to refresh.
- Profile 7 skipped in this variant: schema_change runs only as the last profile of the last variant (pi1).
