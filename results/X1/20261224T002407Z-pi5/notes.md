# Notes: X1 run 20261224T002407Z-pi5

- Status: **complete**. Capture `cdc`, pollinginterval in effect: 5 s. Probe runner: ecs.
- Tunnel RTT (harness to SQL Server `SELECT 1`): p50 167.016 ms, p95 178.353 ms, p99 196.964 ms. Latencies below include this path.
- Commit time is the midpoint of send and commit-ack on the probe agent's clock; `db_commit_utc` (SQL Server `SYSUTCDATETIME()`, Docker VM clock) is kept in latencies.csv as a cross-check, so a constant offset there means clock skew, not latency.
- Lakebase exposes compute state and configured CU limits, but not an instantaneous CU value, so `cu_min`/`cu_max` are the configured autoscaling limits; CU-hours come from system.billing.usage.
- Warm-up (first change after start, before profile 1): 3 of 3 row(s) visible; first after 3412.917 ms, max 3412.917 ms. Warm-up probes are flagged `warmup=1` in latencies.csv and excluded from every stat and from `changes`.
- **idle**: n=604, p50 3554.619 ms, p95 5823.066 ms, max 6375.657 ms; reconcile clean. 1 probe/s for 600s, no workload
- **steady**: n=1206, p50 3929.255 ms, p95 6073.38 ms, max 6722.665 ms; reconcile clean. mixed I/U/D 60/30/10
- **burst**: n=76, p50 3875.148 ms, p95 11238.447 ms, max 13711.018 ms; reconcile clean. 50000 rows in one transaction per DB
- **hot_row**: n=303, p50 3732.188 ms, p95 6006.96 ms, max 6429.037 ms; reconcile clean. 200 updates/s over 10 rows; final-state correctness is the key result
- **deletes**: n=100, p50 3896.41 ms, p95 9564.928 ms, max 14508.416 ms; reconcile clean. 10000 deletes in 10 transactions
- **outage**: n=1028, p50 140903.057 ms, p95 599557.208 ms, max 650907.182 ms; reconcile clean. apply path cut for 600s under 100 rows/s; catch-up = last pre-restore probe visible minus restore time
- **coldstart**: n=2, p50 7237.383 ms, p95 7237.383 ms, max 7237.383 ms; reconcile clean. suspended after 0.3s; raw cold start ms [1266.781, 1179.008, 1223.939]; e2e latency ms [7237.383]
- Cost method: estimate: databricks=estimate(min CU x CU price; no billing rows yet); aws=estimate(price x resource-hours). Billing data lags by hours; re-run `sqllb-bench cost --arch X1 --run 20261224T002407Z-pi5` later to refresh.
- Profile 7 skipped in this variant: schema_change runs only as the last profile of the last variant (pi1).
