"""Synthetic D5 CDC events written straight to the Zerobus landing tables.

Validates Zerobus (auth, grants, record shape) and the downstream AUTO CDC ->
synced table -> Lakebase chain without the SQL Server path. Records have exactly the
shape the Debezium Server Zerobus sink writes in payload.mode=typed (see
archs/d5/databricks/00-landing.sql). Keys are negative, so they can never collide
with real source rows; `delete` removes them again.

  python zerobus_synthetic.py {insert|update|delete} [--keys 2]

Credentials come from the environment (never argv): DATABRICKS_SP_CLIENT_ID,
DATABRICKS_SP_CLIENT_SECRET. Prints one JSON line per table with ack timing.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

from zerobus.sdk.shared import AckCallback, StreamConfigurationOptions, TableProperties
from zerobus.sdk.sync import ZerobusSdk

WORKSPACE_URL = "https://fe-sandbox-lakebase-sqlserver.cloud.databricks.com"
ENDPOINT = "7474653045314606.zerobus.us-west-2.cloud.databricks.com"
SCHEMA = "lakebase_sqlserver_catalog.sqllb_d5"
OPS = {"insert": "c", "update": "u", "delete": "d"}


class Acks(AckCallback):
    def __init__(self) -> None:
        super().__init__()
        self.last = -1
        self.errors: list[str] = []

    def on_ack(self, offset: int) -> None:
        self.last = offset

    def on_error(self, offset: int, error_message: str) -> None:
        self.errors.append(f"{offset}: {error_message}")


def cdc_meta(op: str, now_ms: int, serial: int) -> dict:
    # Fixed-width hex LSNs like Debezium's SQL Server Lsn.toString(); time-based so later
    # phases always sort after earlier ones. Real LSNs are far larger, keys never overlap.
    lsn = f"00000000:{now_ms // 1000:08x}:{serial:04x}"
    return {
        "__deleted": "true" if op == "d" else "false",
        "cdc_op": op,
        "cdc_source_ts_ms": now_ms,
        "cdc_source_commit_lsn": lsn,
        "cdc_source_change_lsn": lsn,
        "cdc_source_event_serial_no": 2 if op == "u" else 1,
        "cdc_ts_ms": now_ms,
    }


def probe_row(op: str, key: int, serial: int = 1) -> dict:
    now_ms = int(time.time() * 1000)
    return {
        "probe_id": key,
        "run_id": "zerobus-synthetic",
        "op_seq": {"c": 0, "u": 1, "d": 1}[op],
        "client_sent_utc": now_ms * 1000,
        "db_commit_utc": now_ms * 1000,
        "payload": f"synthetic {op}",
        **cdc_meta(op, now_ms, serial),
    }


def order_row(op: str, key: int, serial: int = 1) -> dict:
    now_ms = int(time.time() * 1000)
    return {
        "order_id": key,
        "customer_id": 1000 + abs(key) % 1000,
        "status": {"c": "NEW", "u": "PAID", "d": "PAID"}[op],
        "amount": f"{abs(key) % 1000}.25",
        "note": f"synthetic {op} ü",
        "version": {"c": 1, "u": 2, "d": 2}[op],
        "updated_utc": now_ms * 1000,
        **cdc_meta(op, now_ms, serial),
    }


def probe_rows(op: str, keys: int) -> list[dict]:
    return [probe_row(op, -i, i) for i in range(1, keys + 1)]


def order_rows(op: str, keys: int) -> list[dict]:
    return [order_row(op, -i, i) for i in range(1, keys + 1)]


def send(sdk: ZerobusSdk, table: str, rows: list[dict]) -> dict:
    acks = Acks()
    t0 = time.monotonic()
    stream = sdk.create_stream(
        os.environ["DATABRICKS_SP_CLIENT_ID"],
        os.environ["DATABRICKS_SP_CLIENT_SECRET"],
        TableProperties(table),
        StreamConfigurationOptions(ack_callback=acks),
    )
    t_open = time.monotonic()
    try:
        for r in rows:
            stream.ingest_record_offset(json.dumps(r))
        stream.flush()
    finally:
        stream.close()
    t_done = time.monotonic()
    return {
        "table": table,
        "records": len(rows),
        "last_acked_offset": acks.last,
        "errors": acks.errors,
        "open_stream_ms": round((t_open - t0) * 1000),
        "ingest_to_durable_ms": round((t_done - t_open) * 1000),
        "sent_utc_ms": int(time.time() * 1000),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("phase", choices=sorted(OPS))
    ap.add_argument("--keys", type=int, default=2)
    args = ap.parse_args()
    op = OPS[args.phase]
    sdk = ZerobusSdk(ENDPOINT, WORKSPACE_URL)
    ok = True
    for table, rows in (
        (f"{SCHEMA}.landing_probe", probe_rows(op, args.keys)),
        (f"{SCHEMA}.landing_orders", order_rows(op, args.keys)),
    ):
        res = send(sdk, table, rows)
        ok = ok and not res["errors"]
        print(json.dumps(res))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
