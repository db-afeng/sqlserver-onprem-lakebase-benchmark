# Notes: D3 run 20261224T071225Z-pi1

- Status: **complete**. Capture `cdc`, pollinginterval in effect: 1 s. Probe runner: ecs.
- Tunnel RTT (harness to SQL Server `SELECT 1`): p50 166.558 ms, p95 178.963 ms, p99 198.01 ms. Latencies below include this path.
- Commit time is the midpoint of send and commit-ack on the probe agent's clock; `db_commit_utc` (SQL Server `SYSUTCDATETIME()`, Docker VM clock) is kept in latencies.csv as a cross-check, so a constant offset there means clock skew, not latency.
- Lakebase exposes compute state and configured CU limits, but not an instantaneous CU value, so `cu_min`/`cu_max` are the configured autoscaling limits; CU-hours come from system.billing.usage.
- Warm-up (first change after start, before profile 1): 3 of 3 row(s) visible; first after 1537.101 ms, max 2151.841 ms. Warm-up probes are flagged `warmup=1` in latencies.csv and excluded from every stat and from `changes`.
- **outage**: n=1021, p50 109393.453 ms, p95 568232.376 ms, max 619223.593 ms; reconcile clean. apply path cut for 600s under 100 rows/s; catch-up = last pre-restore probe visible minus restore time
- **coldstart**: n=0, p50 None ms, p95 None ms, max None ms; reconcile clean. suspended after 808.1s; raw cold start ms [1212.99]; e2e latency ms []
- **schema_change**: n=371, p50 2163.25 ms, p95 3023.226 ms, max 4538.766 ms; reconcile clean. outcome: not_propagated_pipeline_ok; harness hook on bench_cdc with capture instance dbo_orders_v2
- Cost method: estimate: databricks=estimate(min CU x CU price; no billing rows yet); aws=estimate(price x resource-hours). Billing data lags by hours; re-run `sqllb-bench cost --arch D3 --run 20261224T071225Z-pi1` later to refresh.
