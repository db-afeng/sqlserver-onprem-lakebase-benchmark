# Notes: X1 run 20261224T071225Z-pi1

- Status: **complete**. Capture `cdc`, pollinginterval in effect: 1 s. Probe runner: ecs.
- Tunnel RTT (harness to SQL Server `SELECT 1`): p50 166.799 ms, p95 178.482 ms, p99 193.438 ms. Latencies below include this path.
- Commit time is the midpoint of send and commit-ack on the probe agent's clock; `db_commit_utc` (SQL Server `SYSUTCDATETIME()`, Docker VM clock) is kept in latencies.csv as a cross-check, so a constant offset there means clock skew, not latency.
- Lakebase exposes compute state and configured CU limits, but not an instantaneous CU value, so `cu_min`/`cu_max` are the configured autoscaling limits; CU-hours come from system.billing.usage.
- Warm-up (first change after start, before profile 1): 3 of 3 row(s) visible; first after 2248.835 ms, max 2248.835 ms. Warm-up probes are flagged `warmup=1` in latencies.csv and excluded from every stat and from `changes`.
- **outage**: n=1022, p50 137714.715 ms, p95 595662.594 ms, max 646711.512 ms; reconcile clean. apply path cut for 600s under 100 rows/s; catch-up = last pre-restore probe visible minus restore time
- **coldstart**: n=2, p50 7430.742 ms, p95 7430.742 ms, max 7430.742 ms; reconcile clean. suspended after 0.3s; raw cold start ms [1169.706, 1323.144, 1178.66]; e2e latency ms [7430.742]
- **schema_change**: n=371, p50 2283.852 ms, p95 3117.053 ms, max 4287.607 ms; reconcile clean. outcome: propagated_automatically; harness hook on bench_cdc with capture instance dbo_orders_v2
- Cost method: estimate: databricks=estimate(min CU x CU price; no billing rows yet); aws=estimate(price x resource-hours). Billing data lags by hours; re-run `sqllb-bench cost --arch X1 --run 20261224T071225Z-pi1` later to refresh.
