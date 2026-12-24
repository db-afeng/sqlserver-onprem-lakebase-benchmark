# Notes: D4 run 20261224T071225Z-pi1

- Status: **complete**. Capture `cdc`, pollinginterval in effect: 1 s. Probe runner: ecs.
- Tunnel RTT (harness to SQL Server `SELECT 1`): p50 166.76 ms, p95 178.63 ms, p99 192.821 ms. Latencies below include this path.
- Commit time is the midpoint of send and commit-ack on the probe agent's clock; `db_commit_utc` (SQL Server `SYSUTCDATETIME()`, Docker VM clock) is kept in latencies.csv as a cross-check, so a constant offset there means clock skew, not latency.
- Lakebase exposes compute state and configured CU limits, but not an instantaneous CU value, so `cu_min`/`cu_max` are the configured autoscaling limits; CU-hours come from system.billing.usage.
- Warm-up (first change after start, before profile 1): 3 of 3 row(s) visible; first after 6326.167 ms, max 11572.499 ms. Warm-up probes are flagged `warmup=1` in latencies.csv and excluded from every stat and from `changes`.
- **outage**: n=1021, p50 153225.95 ms, p95 612230.209 ms, max 656234.993 ms; reconcile MISMATCH (missing 0, extra 0, different 3). apply path cut for 600s under 100 rows/s; catch-up = last pre-restore probe visible minus restore time
- **coldstart**: n=2, p50 3669.506 ms, p95 3669.506 ms, max 3669.506 ms; reconcile MISMATCH (missing 0, extra 0, different 3). suspended after 292.6s; raw cold start ms [1219.255, 1159.513, 1145.663]; e2e latency ms [3669.506]
- **schema_change**: n=370, p50 9024.538 ms, p95 43927.597 ms, max 61974.287 ms; reconcile MISMATCH (missing 0, extra 0, different 3). outcome: not_propagated_pipeline_ok; harness hook on bench_cdc with capture instance dbo_orders_v2
- Cost method: estimate: databricks=estimate(min CU x CU price; no billing rows yet); aws=estimate(price x resource-hours). Billing data lags by hours; re-run `sqllb-bench cost --arch D4 --run 20261224T071225Z-pi1` later to refresh.
