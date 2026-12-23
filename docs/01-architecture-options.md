# SQL Server (on-prem) → Lakebase: Architecture Options

Status: rev 5 (2026-12-23). X7/X8 removed. Environment and Cloudflare Mesh topology confirmed. Probe harness moved to AWS
Goal: measure end-to-end **latency** and **cost** of propagating INSERT/UPDATE/DELETE from an on-prem SQL Server into Databricks Lakebase (Postgres) for real-time / near-real-time use cases.

Items tagged **[U]** are unverified (search summaries, internal-only sources, or general knowledge not checked against docs). Confirm them before relying on them.

---

## 0. Scoping decisions

| # | Decision | Implication |
|---|---|---|
| 1 | **AWS only**, region **us-west-2**. AWS account `332745928618` (FE sandbox), CLI profile `aws-sandbox-field-eng_databricks-sandbox-admin` | Azure services are out. All AWS resources go in us-west-2 |
| 2 | **Simulated on-prem**: **SQL Server 2022 Developer in Docker** on a local Mac (arm64, Rosetta), connected to AWS via a **Cloudflare Tunnel** (`onprem-sqlserver`, dashboard-managed, no domain) plus a **Cloudflare Mesh node** (formerly WARP Connector) on an AWS relay | SQL Server 2025 Change Event Streaming is unavailable (Windows only). Topology in §1 |
| 3 | Databricks workspace `fe-sandbox-lakebase-sqlserver` (ID 7474653045314606, Enterprise), workspace profile **`sqlserver-lakebase`**, account profile **`fe-aws-account`**. LFC integrated CDC Beta enabled | The workspace runs in a customer-managed VPC `vpc-01b749c92f0d38da6` (10.28.0.0/16). No NCC is attached yet |
| 4 | **Open-source and AWS/Databricks cloud-native only** | Commercial CDC is out |
| 5 | **Design aim: p95 between 1 s and 60 s** | Architectures are best guesses. Results above 60 s are valid findings |
| 6 | **Lakebase autoscaling under test: 2–16 CU**, scale-to-zero enabled | Same compute config for every architecture. **Cold start measured in every test** |
| 7 | **Kafka = Amazon MSK Provisioned. Debezium on Kafka Connect (MSK Connect) in AWS** | All capture agents run in AWS and pull from SQL Server through the tunnel |
| 8 | **Budget:** Cloudflare must stay on the Free plan. No cap on AWS/Databricks spend | All resources tagged. Expensive always-on pieces are stopped between test sessions where possible |
| 9 | **Scope:** X7 (DIY CT poller) and X8 (Kinesis → Lambda) removed (2026-12-23) | 7 architectures remain |

---

## 1. Key research findings that shape the design

### Source-side capture (SQL Server on Linux container)

| Mechanism | What it gives | Used by | Notes |
|---|---|---|---|
| **CDC** | Full row images from the log via the capture job | Debezium, AWS DMS | Needs **SQL Server Agent** (`MSSQL_AGENT_ENABLED=true`). Capture job `pollinginterval` default 5 s, tunable |
| **Change Tracking (CT)** | PK + op + changed-column mask | LFC (preferred if both on) | Lightweight. Requires a PK. Can't coexist with CDC on the same DB |
| ~~Change Event Streaming~~ | n/a | n/a | Out: Windows-only, Azure Event Hubs only |

- **Apple Silicon caveat:** the SQL Server image is amd64-only and runs via Rosetta. Emulation adds CPU overhead to the capture job, equally for every path. Record the host spec. A cloud x86 "on-prem" VM is the fallback if emulation is unstable.

### MSK and Kafka Connect (decision 7)

**MSK Provisioned (Standard brokers):** the most common production deployment, with a tunable and stable latency profile. Serverless is multi-tenant with fixed quotas and no broker config [U]. Sizing: **3 × `kafka.m7g.large`** across 3 AZs, RF=3, `min.insync.replicas=2`, producer `acks=all`, TLS, IAM auth. **Kafka Connect on MSK Connect**, falling back to self-managed Connect on ECS Fargate if MSK Connect can't run Debezium 3.x [U, verify first].

### Network topology (Cloudflare Tunnel + Mesh, all capture in AWS)

```
 ┌──────────── Mac ("on-prem"), Docker network 172.28.0.0/24 ─────────────┐
 │ SQL Server 2022 container 172.28.0.10:1433                              │
 │ cloudflared container (tunnel "onprem-sqlserver", route 172.28.0.0/24)  │──┐
 │ workload generator                                                      │  │
 └──────────────────────────────────────────────────────────────────────────┘  │
                                   Cloudflare edge (Sydney ⇄ US West)  ◀───────┘
                                                 ▲
 ┌──────────────────── Benchmark VPC 10.20.0.0/16 (us-west-2) ──────────────────────┐
 │ Mesh node EC2 (public subnet, src/dst check off) ◀── route 172.28.0.0/24          │
 │   ▲ private route tables: 172.28.0.0/24 and 100.96.0.0/12 → Mesh node ENI         │
 │   ├── MSK Connect: Debezium source (D3, D4, X1) ─▶ MSK Provisioned (private)       │
 │   ├── ECS Fargate: Debezium Server (X2, D5, D3-K), probe harness                   │
 │   ├── DMS replication instance (X3)                                                │
 │   └── internal NLB :1433 (IP target 172.28.0.10, AZ "all") ◀── VPC endpoint service│
 │                                       ◀── Databricks NCC private endpoint ◀── LFC (D2)
 │ NAT gateway (1 Elastic IP) ─▶ Lakebase / Zerobus / Kinesis public endpoints        │
 └──────────────────────────────────────────────────────────────────────────────────────┘
       ▲ VPC peering (enabled at the D3/D4 stage)
 Workspace VPC 10.28.0.0/16 (classic compute for Spark RTM / micro-batch)
```

- **Inbound to SQL Server:** AWS hosts route `172.28.0.0/24` to the **Mesh node ENI**. The Mesh node carries the traffic over Cloudflare to the `onprem-sqlserver` tunnel, whose `cloudflared` container proxies it to `172.28.0.10:1433`. Cloudflare routes: `172.28.0.0/24` → tunnel, `10.20.0.0/16` → Mesh node (return path).
- **Mesh node requirements** (Cloudflare docs): Ubuntu 22.04/24.04 amd64/arm64, **≥ 3 vCPU**, `cloudflare-mesh` package, `warp-cli --accept-tos connector new <TOKEN>`, IP forwarding on, **source/destination check off**, and VPC route `100.96.0.0/12` → node. Its device profile's split tunnels must send `172.28.0.0/24` through Cloudflare, since the default exclude list contains `172.16.0.0/12`. MTU guidance is 1280, so TCP MSS is clamped to 1240 on the node. Free plan supported.
- **Serverless LFC (D2):** NCC private endpoint → VPC endpoint service (acceptance required, allowed principal `arn:aws:iam::565502421330:role/private-connectivity-role-us-west-2`, PrivateLink inbound-rule enforcement **off**) → internal NLB → IP target `172.28.0.10` (outside the VPC, AZ `all`) → Mesh route. The NCC rule's domain name (e.g. `sqlserver.onprem.sqllb-bench.internal`) must equal the host in the UC connection. Account admin is required (`fe-aws-account`).
- **Spark → MSK (D3/D4):** VPC peering between the workspace VPC (10.28.0.0/16) and the benchmark VPC (10.20.0.0/16). The workspace SG already allows all egress. It needs one route in the workspace private route table (`rtb-03e5b17d602f1e47e`). That route table belongs to another Terraform stack, so the route is added only at the D3/D4 stage.
- **Egress to Lakebase:** one NAT gateway, so one stable Elastic IP. Workspace IP access lists are currently **disabled**, so no allowlisting is needed today.
- **RTT:** the user is in Australia, so the Mac ↔ us-west-2 round trip is **~150 ms or more** through Cloudflare (Sydney PoP). Every Debezium/DMS/LFC poll query crosses it, so it inflates absolute latency against a typical in-region Direct Connect. It is reported separately (§4), and an optional low-RTT control run is proposed.

### Target-side facts (Lakebase)
- Autoscale 0.5–64 CU with **max − min ≤ 16**. Scale-to-zero only when max ≤ 32. **2–16 CU satisfies both.** Suspend timeout 60 s – 7 d.
- Max connections at 2–16 autoscale ≈ the 16 CU limit (~3,597) [verify].
- ~$0.092/CU-hr (us-east-1) [U]. Always-On 25% discount after 24 h.
- Auth: native PG roles for external writers. No FDWs, no pg_cron, no wal2json.
- Whether idle open connections prevent suspension is undocumented [U]. Measured per architecture.

### Databricks building-block facts
- **LFC integrated CDC (D2):** serverless, Continuous mode Beta (enabled), latency unpublished. SQL Server and Oracle only. The on-prem connection may need to be created in SQL rather than the UI.
- **Synced tables, Continuous mode:** 15 s min interval, ~10–15 s observed lag, requires CDF, ~150 rows/s/CU published.
- **Spark RTM:** classic dedicated compute, DBR 18 LTS+, Kafka/MSK and Kinesis sources, Lakebase sink (upsert). Delete handling undocumented.
- **Zerobus:** ~150 ms ack, ~5 s Delta visibility, no CDF on Zerobus tables.

---

## 2. Architectures in scope (7)

D-x = through Databricks compute. X-x = straight to Lakebase from non-Databricks compute. All latencies are best-guess estimates.

### D2. LFC Integrated CDC (Continuous, Beta) → Delta → Continuous synced table → Lakebase *(fully managed Databricks path)*
```
SQL Server (CT) ◀──pull── LFC integrated pipeline (serverless, continuous, via NCC → NLB → Mesh) ──▶ Delta (CDF on)
   ──▶ Synced table (Continuous) ──▶ Lakebase
```
- **Best guess:** tens of seconds to a few minutes. **Cost:** serverless pipeline + synced-table DBUs, Lakebase CU. **Ops:** lowest

### D3. Debezium (MSK Connect) → MSK → Spark RTM → Lakebase sink *(lowest latency via Databricks)*
```
SQL Server (CDC) ◀──pull── Debezium source on MSK Connect ──▶ MSK ──▶ Spark RTM (classic, DBR 18+) ──▶ Lakebase sink
```
- **Best guess:** ~0.2–2 s + capture interval + tunnel. **Cost:** MSK, MSK Connect, always-on classic cluster, Lakebase. **Ops:** high. Deletes need verification
- **Variant D3-K:** Debezium Server (ECS) → Kinesis → RTM (no Kafka Connect or MSK). Optional

### D4. Debezium (MSK Connect) → MSK → Spark micro-batch (foreachBatch MERGE) → Lakebase + Delta bronze
- Same capture as D3. Triggers of 1 s / 5 s / 10 s. Full upsert + delete via JDBC, plus Delta bronze. **Best guess:** ~1–10 s + capture + tunnel

### D5. Debezium Server (ECS) → Zerobus → Delta → SDP AUTO CDC → Continuous synced table → Lakebase *(no Kafka, mostly serverless)*
- **Best guess:** ~20–40 s. **Risk:** Debezium Server Zerobus sink unverified. Fallback: HTTP sink → Zerobus SDK relay

### X1. Debezium (MSK Connect) → MSK → Debezium JDBC sink (MSK Connect) → Lakebase *(OSS baseline, closest to the customer's stack)*
- **Best guess:** ~1–5 s + capture + tunnel. Shares the MSK topic with D3/D4: **one capture, three apply engines**

### X2. Debezium Server (ECS, JDBC sink) → Lakebase *(minimal footprint)*
- **Best guess:** ~1–3 s + capture + tunnel. **Cost:** one Fargate task. Weaker delivery guarantees than Kafka Connect

### X3. AWS DMS (CDC) → Lakebase *(AWS-managed)*
- **Best guess:** seconds to tens of seconds. **Cost:** DMS instance (~$0.176/hr r5.large [U]). Instance-based (not Serverless) for tuning knobs

---

## 3. Shortlist summary

| ID | Path | Capture | Capture agent | Best-guess latency | Main cost components | Ops |
|---|---|---|---|---|---|---|
| D2 | LFC integrated CDC (Beta) → synced | CT | Databricks serverless | 15 s – few min | serverless pipelines, NLB, Lakebase | Low |
| D3 | Debezium → MSK → Spark RTM | CDC | MSK Connect | 0.2–2 s + capture | MSK, MSK Connect, classic cluster, Lakebase | High |
| D4 | Debezium → MSK → Spark micro-batch | CDC | MSK Connect | 1–10 s + capture | MSK, MSK Connect, cluster, Lakebase | High |
| D5 | Debezium Server → Zerobus → SDP → synced | CDC | ECS Fargate | 20–40 s | ECS, Zerobus, SDP, sync, Lakebase | Med |
| X1 | Debezium → MSK → JDBC sink | CDC | MSK Connect | 1–5 s + capture | MSK, MSK Connect, Lakebase | High |
| X2 | Debezium Server JDBC sink | CDC | ECS Fargate | 1–3 s + capture | ECS, Lakebase | Low-Med |
| X3 | AWS DMS | CDC | DMS instance | s – 10s of s | DMS, Lakebase | Low |

"+ capture" = SQL Server CDC capture-job interval (5 s default). CDC architectures run once at the default and once tuned (`pollinginterval` = 1 s). Shared infrastructure for all of them: Mesh node, NAT, tunnel.

### Excluded (and why)

| Option | Reason |
|---|---|
| X7 DIY CT poller | Removed from scope by user (2026-12-23) |
| X8 Debezium Server → Kinesis → Lambda | Removed from scope by user (2026-12-23) |
| D1 LFC standard (gateway + triggered) | Triggered-only, ≥5 min recommended interval. Optional reference control |
| D6 / X4 CES → Event Hubs | Azure-only, and CES is Windows-only |
| X5 Estuary, X6 Qlik/Striim/GoldenGate, Fivetran, Airbyte, Confluent Cloud | Commercial (decision 4) |
| MSK Serverless | Less representative of production latency (decision 7) |
| ADF CDC, Fabric mirroring, Azure DMS, Google Datastream | Wrong cloud, or no Postgres target |
| Postgres FDW pull | Lakebase has no FDWs |
| Hybrid via self-managed PG + logical replication | Extra hop, no benefit |

---

## 4. Benchmark methodology (draft)

### Source databases (one SQL Server 2022 container)
| Source DB | Capture | Architectures |
|---|---|---|
| `bench_cdc` | CDC | D3, D4, D5, X1, X2, X3 (one Debezium → MSK capture fans out to D3/D4/X1) |
| `bench_ct` | Change Tracking | D2 |

The workload generator runs on the Mac (local to SQL Server, like an on-prem app) and writes identical operations to both DBs.

### Lakebase target configuration (identical for every architecture)
- One Lakebase project per architecture. Autoscale **2–16 CU**, scale-to-zero on, short suspend timeout (~5 min). CU timeline recorded every run.

### Latency measurement
- **Probe harness runs in AWS** (ECS task in the benchmark VPC), not on the Mac. Lakebase polling is ~1–2 ms away, so visibility detection is precise.
- Probe write: harness → SQL Server through the tunnel. Commit time is estimated on the harness clock as the **midpoint of send and commit-ack**. The error is about half the RTT asymmetry, which is small. SQL Server's own `SYSUTCDATETIME()` is also recorded as a cross-check.
- Latency = first-visible time in Lakebase (harness clock, ~10 ms poll) − estimated commit time. Report p50 / p95 / p99 / max.
- **Tunnel RTT** (harness ⇄ SQL Server `SELECT 1`) is sampled continuously and reported next to every result. It lets readers translate results to a customer's real network path (e.g. Direct Connect at ~5–20 ms).
- **Optional low-RTT control:** repeat one CDC architecture (e.g. X1) with SQL Server on an x86 EC2 in a separate "on-prem" VPC in us-west-2. That isolates how much of the latency is distance rather than the pipeline.

### Lakebase cold start and autoscaling (every test)
1. **Suspendability:** idle with the apply engine running. Does compute suspend, and after how long?
2. **Raw cold start:** fresh connection → first `SELECT 1` on suspended compute (≥ 3 samples).
3. **End-to-end cold start:** probe written while suspended. Commit → visible, plus apply-engine retry/reconnect behaviour. The harness starts polling only after the commit.
4. **Scale-up / scale-down responsiveness** under the steady and burst profiles.
5. Never suspends → reported as N/A, and idle cost reflects the 2 CU floor.

### Workload profiles
1. Idle trickle (1 probe/s) · 2. Steady 100 / 1,000 rows/s mixed I/U/D · 3. Burst 50k rows in one txn · 4. Hot-row updates · 5. Deletes · 6. Outage/recovery (10 min) · 7. Schema change (add column) · 8. Cold start

### Correctness
- Final-state reconciliation: row counts + per-row hash (SQL Server `HASHBYTES` vs Postgres `md5`).

### Cost
- Databricks: `system.billing.usage` × `list_prices` by tags and Lakebase project. AWS: CUR / Cost Explorer by `project` and `architecture` tags. Shared infrastructure (Mesh node, NAT, NLB, MSK) allocated by share.
- Normalize to $/hour idle, $/million changes, $/month at the steady profile.

### Fairness controls
- Same Lakebase config, region, tunnel path and CDC capture settings within a run.

---

## 5. Remaining open items
1. **MSK Connect vs Debezium 3.x compatibility.** Otherwise use self-managed Connect on ECS.
2. **D2 path validation first:** NCC → endpoint service → NLB → Mesh → tunnel → SQL Server.
3. **Verify early:** Debezium Server Zerobus sink (D5), RTM sink deletes (D3), synced-table throughput, Lakebase suspension with idle connections.
4. **Rosetta stability** for SQL Server Agent / CDC capture.
5. **Workspace route for peering** (D3/D4) lives in another Terraform stack's route table. Confirm that stack won't strip it.

---

## Sources (selected)
- LFC SQL Server integrated CDC: https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/sql-server-integrated-pipeline · on-prem networking: https://docs.databricks.com/aws/en/security/network/onprem/lakeflow-connect · private connectivity to VPC resources: https://docs.databricks.com/aws/en/security/network/serverless-network-security/pl-to-internal-network
- Cloudflare Mesh (formerly WARP Connector): https://developers.cloudflare.com/mesh/get-started/ · https://developers.cloudflare.com/mesh/best-practices/ · https://developers.cloudflare.com/mesh/features/routes/
- Synced tables: https://docs.databricks.com/aws/en/oltp/projects/sync-tables · Lakebase computes: https://docs.databricks.com/aws/en/oltp/projects/manage-computes
- RTM: https://docs.databricks.com/aws/en/structured-streaming/real-time/reference · Lakebase sink: https://docs.databricks.com/aws/en/structured-streaming/lakebase
- Zerobus: https://docs.databricks.com/aws/en/ingestion/zerobus-quotas
- Debezium SQL Server: https://debezium.io/documentation/reference/stable/connectors/sqlserver.html · JDBC sink: https://debezium.io/documentation/reference/stable/connectors/jdbc.html · Debezium Server: https://debezium.io/documentation/reference/stable/operations/debezium-server.html
- AWS DMS SQL Server source: https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Source.SQLServer.html
