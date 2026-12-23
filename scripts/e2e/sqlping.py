#!/usr/bin/env python3
"""SELECT 1 / RTT probe for the on-prem SQL Server path (runs on AWS hosts).

Reads the Secrets Manager JSON for the login from stdin (host, port, username,
password), so the password never appears on argv or in SSM command history:

  aws secretsmanager get-secret-value --secret-id sqllb-bench/sqlserver/bench-reader \
      --query SecretString --output text | python3 sqlping.py --samples 200

Prints one JSON object: TCP connect times, TDS login time, a SELECT 1 identity
check, per-query SELECT 1 round trips over one persistent connection
(p50/p95/p99), and a ~1.6 MB result fetch that would stall on an MTU/MSS black hole.
Needs pyodbc + "ODBC Driver 18 for SQL Server".
"""
import argparse
import json
import socket
import statistics
import sys
import time


def pct(values, p):
    """Nearest-rank-free inclusive percentile (same as statistics.quantiles inclusive)."""
    if len(values) == 1:
        return values[0]
    q = statistics.quantiles(values, n=100, method="inclusive")
    return q[p - 1]


def summary(values):
    return {
        "n": len(values),
        "p50": round(pct(values, 50), 2),
        "p95": round(pct(values, 95), 2),
        "p99": round(pct(values, 99), 2),
        "min": round(min(values), 2),
        "max": round(max(values), 2),
        "mean": round(statistics.fmean(values), 2),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--samples", type=int, default=200)
    ap.add_argument("--interval-ms", type=float, default=50.0)
    ap.add_argument("--tcp-samples", type=int, default=20)
    ap.add_argument("--database", default="bench_cdc")
    ap.add_argument("--host", help="override the secret's host (e.g. the NLB DNS name)")
    args = ap.parse_args()

    cfg = json.load(sys.stdin)
    host = args.host or cfg["host"]
    port = int(cfg.get("port", 1433))
    out = {"target": f"{host}:{port}", "login": cfg["username"], "database": args.database}

    tcp = []
    for _ in range(args.tcp_samples):
        t = time.perf_counter()
        s = socket.create_connection((host, port), timeout=15)
        tcp.append((time.perf_counter() - t) * 1000)
        s.close()
        time.sleep(0.05)
    out["tcp_connect_ms"] = summary(tcp)

    import pyodbc  # imported late so the TCP check still reports if the driver is missing

    pw = cfg["password"].replace("}", "}}")
    cs = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={host},{port};DATABASE={args.database};UID={cfg['username']};PWD={{{pw}}};"
        "Encrypt=yes;TrustServerCertificate=yes;Connection Timeout=30"
    )
    t = time.perf_counter()
    cn = pyodbc.connect(cs, autocommit=True)
    out["login_ms"] = round((time.perf_counter() - t) * 1000, 2)
    cfg = cs = pw = None  # drop secrets
    cur = cn.cursor()

    row = cur.execute(
        "SELECT 1, SUSER_SNAME(), @@SERVERNAME, CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(32)), "
        "(SELECT net_transport FROM sys.dm_exec_connections WHERE session_id = @@SPID), "
        "(SELECT client_net_address FROM sys.dm_exec_connections WHERE session_id = @@SPID)"
    ).fetchone()
    out["select1"] = {
        "result": row[0],
        "login_name": row[1],
        "server_name": row[2],
        "server_version": row[3],
        "net_transport": row[4],
        "client_address_seen_by_server": row[5],
    }

    rtt = []
    for _ in range(args.samples):
        t = time.perf_counter()
        cur.execute("SELECT 1")
        cur.fetchone()
        rtt.append((time.perf_counter() - t) * 1000)
        time.sleep(args.interval_ms / 1000)
    out["select1_rtt_ms"] = summary(rtt)

    # ~1.6 MB in one result set: many full-size packets in the server->client direction.
    t = time.perf_counter()
    rows = cur.execute(
        "SELECT TOP (200) REPLICATE(CAST('x' AS varchar(max)), 8000) FROM sys.all_objects"
    ).fetchall()
    nbytes = sum(len(r[0]) for r in rows)
    out["large_result"] = {"bytes": nbytes, "ms": round((time.perf_counter() - t) * 1000, 2)}
    cn.close()
    print(json.dumps(out))


if __name__ == "__main__":
    main()
