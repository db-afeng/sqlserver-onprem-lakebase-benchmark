# X2 smoke

- Result directory: /Users/alex.feng/Documents/db-projects/sqllb-bench-state/results/X2/smoke/smoke-20261223T050932Z
- Source writes: 32 row operations
- Capture metadata: {"database":"bench_cdc","capture_agent":"cdc_capture_job","is_published":false,"pollinginterval_s":5,"capture_job_present":true,"restored_evidence_utc":"2026-12-23T05:00:15.9507563"}
- Random jitter: 0-5 seconds before every source write
- Postgres polling: one persistent psql connection
- Delete verification: target rows reached count 0 for both tables
- Restart proof: service stopped and started; restart log excerpt is in restart-offset-log.txt
- Startup-bound samples are labeled in `summary.json` and excluded from steady-state p50/max: `probe.insert.first-after-start` (33920 ms) and `probe.restart-insert` (21421 ms).
