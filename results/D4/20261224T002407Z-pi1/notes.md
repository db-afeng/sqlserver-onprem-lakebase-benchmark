# Notes: D4 run 20261224T002407Z-pi1

- Status: **failed**. Capture `cdc`, pollinginterval in effect: 1 s. Probe runner: ecs.
- Tunnel RTT (harness to SQL Server `SELECT 1`): p50 166.454 ms, p95 178.695 ms, p99 192.941 ms. Latencies below include this path.
- Commit time is the midpoint of send and commit-ack on the probe agent's clock; `db_commit_utc` (SQL Server `SYSUTCDATETIME()`, Docker VM clock) is kept in latencies.csv as a cross-check, so a constant offset there means clock skew, not latency.
- Lakebase exposes compute state and configured CU limits, but not an instantaneous CU value, so `cu_min`/`cu_max` are the configured autoscaling limits; CU-hours come from system.billing.usage.
- Warm-up (first change after start, before profile 1): 3 of 3 row(s) visible; first after 3974.558 ms, max 4270.168 ms. Warm-up probes are flagged `warmup=1` in latencies.csv and excluded from every stat and from `changes`.
- **idle**: n=603, p50 4638.315 ms, p95 53867.379 ms, max 79379.762 ms; reconcile MISMATCH (missing 0, extra 0, different 3). 1 probe/s for 600s, no workload
- **steady**: n=1206, p50 6609.952 ms, p95 85076.661 ms, max 138148.778 ms; reconcile MISMATCH (missing 0, extra 0, different 3). mixed I/U/D 60/30/10
- **burst**: n=80, p50 10048.673 ms, p95 37211.938 ms, max 41162.432 ms; reconcile MISMATCH (missing 0, extra 0, different 3). 50000 rows in one transaction per DB
- **hot_row**: n=303, p50 6724.412 ms, p95 84477.112 ms, max 98532.739 ms; reconcile MISMATCH (missing 0, extra 0, different 3). 200 updates/s over 10 rows; final-state correctness is the key result
- **deletes**: n=40, p50 9393.865 ms, p95 15442.807 ms, max 16984.132 ms; reconcile MISMATCH (missing 0, extra 0, different 3). 10000 deletes in 10 transactions
- This variant run FAILED at stage profile:outage (X1 outage-start: AWS SSO token expired, refresh failed). Profiles outage, coldstart and schema_change were not measured here.
- This variant run failed at stage profile:outage (2026-12-24T06:33:38Z): X1 control.sh outage-start could not call AWS because the AWS SSO session expired (refresh failed) mid-run. The harness skips its post-processing on failure, so the profile latency stats were regenerated afterwards from this directory's latencies.csv, rtt.csv and cu_timeline.csv with the harness's own functions (sqllb_bench.results.latency_stats, rtt.rtt_summary_from_csv, lakebase.window_stats; same percentile rule as the completed pi5 run).
- The missing pi1 profiles were measured in run 20261224T071225Z-pi1.
- Cost was not collected for this run (the failure happened before the cost stage).
- workload.log is the shared group workload log, copied from the lead member's (D3) directory after the failure (the harness's collect:results step does this copy and was skipped).
