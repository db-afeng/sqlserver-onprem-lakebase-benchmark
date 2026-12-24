# Notes: D3 run 20261224T002407Z-pi5

- Status: **complete**. Capture `cdc`, pollinginterval in effect: 5 s. Probe runner: ecs.
- Tunnel RTT (harness to SQL Server `SELECT 1`): p50 167.235 ms, p95 178.43 ms, p99 194.183 ms. Latencies below include this path.
- Commit time is the midpoint of send and commit-ack on the probe agent's clock; `db_commit_utc` (SQL Server `SYSUTCDATETIME()`, Docker VM clock) is kept in latencies.csv as a cross-check, so a constant offset there means clock skew, not latency.
- Lakebase exposes compute state and configured CU limits, but not an instantaneous CU value, so `cu_min`/`cu_max` are the configured autoscaling limits; CU-hours come from system.billing.usage.
- Warm-up (first change after start, before profile 1): 3 of 3 row(s) visible; first after 2718.159 ms, max 2736.903 ms. Warm-up probes are flagged `warmup=1` in latencies.csv and excluded from every stat and from `changes`.
- **idle**: n=603, p50 3580.763 ms, p95 5809.684 ms, max 10370.254 ms; reconcile clean. 1 probe/s for 600s, no workload
- **steady**: n=1205, p50 3910.691 ms, p95 6150.01 ms, max 49199.5 ms; reconcile clean. mixed I/U/D 60/30/10
- **burst**: n=74, p50 3879.386 ms, p95 8427.796 ms, max 12059.361 ms; reconcile clean. 50000 rows in one transaction per DB
- **hot_row**: n=302, p50 3665.516 ms, p95 5949.588 ms, max 6377.838 ms; reconcile clean. 200 updates/s over 10 rows; final-state correctness is the key result
- **deletes**: n=101, p50 3820.97 ms, p95 5874.373 ms, max 6664.224 ms; reconcile clean. 10000 deletes in 10 transactions
- **outage**: n=1027, p50 107791.856 ms, p95 569404.624 ms, max 620665.708 ms; reconcile clean. apply path cut for 600s under 100 rows/s; catch-up = last pre-restore probe visible minus restore time
- **coldstart**: n=0, p50 None ms, p95 None ms, max None ms; reconcile clean. suspended after Nones; raw cold start ms [1180.791, 1139.789, 1190.555]; e2e latency ms []
- Cost method: estimate: databricks=system.billing(prorated hourly rows); aws=estimate(price x resource-hours). Billing data lags by hours; re-run `sqllb-bench cost --arch D3 --run 20261224T002407Z-pi5` later to refresh.
- Profile 7 skipped in this variant: schema_change runs only as the last profile of the last variant (pi1).
