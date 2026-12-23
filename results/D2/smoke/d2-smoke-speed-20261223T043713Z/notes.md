# d2-smoke-speed-20261223T043713Z (kind: smoke)

- Variant / LFC run mode: **speed** (pipelines.managedIngestion.continuous.runMode=SPEED), continuous, channel PREVIEW.
- Capture: Change Tracking on `bench_ct`, read by the Lakeflow Connect integrated CDC pipeline (`capture_agent: change_tracking`). pollinginterval: not applicable.
- Source writes: 12. Build-time smoke test with 1-5 samples per (table, op). It shows the path works and the order of magnitude only. It is not a performance result; the orchestrated run (contract §4-§6) is.
- Hop split: APPROXIMATE (+-1 s): Delta _commit_timestamp (Databricks clock, whole seconds) minus Mac-clock times.

| table.op | n | e2e p50 s [min-max] | source->Delta p50 s (approx) | Delta->Lakebase p50 s (approx) |
|---|---|---|---|---|
| probe.insert | 3 | 37.96 [34.75-39.34] | ~32.78 | ~5.18 |
| probe.update | 3 | 28.01 [24.82-31.25] | ~24.42 | ~3.59 |
| probe.delete | 3 | 28.0 [24.84-29.5] | ~24.19 | ~3.82 |
| orders.insert | 1 | 32.54 [32.54-32.54] | ~29.21 | ~3.34 |
| orders.update | 1 | 29.53 [29.53-29.53] | ~27.05 | ~2.47 |
| orders.delete | 1 | 26.51 [26.51-26.51] | ~23.63 | ~2.88 |

Re-emitted from `smoke-speed-1798000629.json` (recorded before the §9 layout); capture state is from the build verification and a read-only check at conversion time.
