# d2-smoke-default-20261223T041716Z (kind: smoke)

- Variant / LFC run mode: **default** ((unset: scale-optimized)), continuous, channel PREVIEW.
- Capture: Change Tracking on `bench_ct`, read by the Lakeflow Connect integrated CDC pipeline (`capture_agent: change_tracking`). pollinginterval: not applicable.
- Source writes: 24. Build-time smoke test with 1-5 samples per (table, op). It shows the path works and the order of magnitude only. It is not a performance result; the orchestrated run (contract §4-§6) is.
- Hop split: APPROXIMATE (+-1 s): Delta _commit_timestamp (Databricks clock, whole seconds) minus Mac-clock times.

| table.op | n | e2e p50 s [min-max] | source->Delta p50 s (approx) | Delta->Lakebase p50 s (approx) |
|---|---|---|---|---|
| probe.insert | 5 | 33.94 [27.55-38.99] | ~28.69 | ~5.25 |
| probe.update | 5 | 39.12 [33.53-45.48] | ~34.77 | ~4.36 |
| probe.delete | 5 | 35.98 [29.61-42.18] | ~31.08 | ~4.9 |
| orders.insert | 3 | 32.82 [29.63-41.54] | ~27.77 | ~5.06 |
| orders.update | 3 | 32.95 [29.76-36.14] | ~28.39 | ~4.56 |
| orders.delete | 3 | 35.38 [32.19-44.63] | ~31.18 | ~4.2 |

Re-emitted from `smoke-default-1797999431.json` (recorded before the §9 layout); capture state is from the build verification and a read-only check at conversion time.
