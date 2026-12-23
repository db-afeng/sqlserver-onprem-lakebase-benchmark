# D2 network path evidence (2026-12-23)

## NCC / private endpoint (infra/stacks/arch-d2, terraform apply)

```
03:44:06Z NCC sqllb-bench-ncc created (c36aaf0e-8761-42e9-bb43-1e7dcb53f1c2); 03:44:07Z rule f836ea66-db2f-41b8-874d-308dafe9e55a CREATING
03:46:34Z rule PENDING, endpoint vpce-01d045133c3f5251a appeared
03:46:36Z accepted on vpce-svc-0334af1032f5b9a76 (aws ec2 accept-vpc-endpoint-connections)
03:47:53Z rule ESTABLISHED
03:48:00Z NCC bound to workspace 7474653045314606
```

Go-signal: `<state>/outputs/rtt-baseline.json` measured 03:40:22Z, rtt_ms p50 169.84 / p95 185.43 / p99 209.67,
NLB target 172.28.0.10 healthy.

## Serverless reachability (archs/d2/nettest.sh, serverless job)

```
03:58Z  resolve_error gaierror(-2, 'Name or service not known')     # NCC not yet propagated
03:59:53Z NETTEST {"resolved": ["172.18.30.166", "172.18.62.196", "172.18.80.245"],
                   "tcp": [{"ok": true, "connect_ms": 171.9}, {"ok": true, "connect_ms": 171.3}, {"ok": true, "connect_ms": 179.5}]}
04:10:21Z NETTEST {"resolved": [...same...], "tcp": [{"ok": true, "connect_ms": 186.6}, ...],
                   "prelogin": {"ok": true, "ms": 187.4, "bytes": 18},
                   "tls": {"ok": true, "ms": 360.6, "tls": "TLSv1.2", "server_bytes": 1732}}
```

## LFC extractor (pipeline 0ac910ba-3d8b-418d-9bec-daa500f23618)

Updates from 03:54Z to 04:05Z failed at the extractor's startup test-connection
(`LegacyTestConnectionService`) with
`INGESTION_GATEWAY_CONNECTION_ERROR.INCORRECT_SOURCE_HOSTNAME_OR_PORT_SPECIFIED_FAILURE` / "Failed to reach
source host", always about 22.6 s after the extractor started. No `lfc_ingest` login reached SQL Server.
The continuous pipeline retried on its own (RETRY_ON_FAILURE). The retry that started 04:05:53Z went through:

```
04:08:34Z Extractor STARTED
04:08:41Z Successfully established TLS connection with the source database.
04:08:43Z Database version: Microsoft SQL Server 2022 (RTM-CU28-GDR) ... Developer Edition (64-bit) on Linux
04:08:51Z Schema Exploration has COMPLETED in 6.70 seconds. Found 2 table(s) in connection `sqllb_bench_d2_sqlserver`.
04:09:17Z Replication tables: 2 CT tables, 0 CDC tables
04:09:29Z Streaming Table sqllb_d2.orders / sqllb_d2.probe created
04:09:46Z extractor_..._orders_snapshot_flow / _probe_snapshot_flow COMPLETED
```

So pipeline serverless compute picked up the private-endpoint rule about 20 min after the workspace binding,
about 8 min later than job serverless. A passive tcpdump on the SQL Server side (04:08:06Z-04:10:56Z) showed
TDS traffic with payload starting 04:08:36Z, alongside the zero-payload NLB health checks.

## Initial snapshot

Two `orders` rows seeded before the pipeline existed (03:53:52Z) were snapshotted by the first successful
update (snapshot id 1797998066820) and appeared in Delta (04:09:46Z) and, after the synced tables were
created, in Lakebase (initial load at about 04:13:30Z / 04:14:40Z). Values matched, including
`d2 snapshot seed 1 – ünïcode` and NULL `note`. `datetime2(7)` `03:53:52.7758133` became
`2026-12-23 03:53:52.775813+00` (microseconds).
