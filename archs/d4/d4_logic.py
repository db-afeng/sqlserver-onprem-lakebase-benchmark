"""Pure helpers for D4's Debezium JSON -> Lakebase apply path.

The Spark driver imports this module inside foreachBatch. Unit tests exercise the
ordering, decimal decoding and SQL parameter shaping without needing Spark.
"""

from __future__ import annotations

import base64
import datetime as dt
import json
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Iterable


UTC = dt.UTC


@dataclass(frozen=True)
class ChangeEvent:
    table: str
    pk: int
    op: str
    after: dict[str, Any] | None
    before: dict[str, Any] | None
    source_ts_ms: int
    commit_lsn: str
    change_lsn: str
    topic: str
    partition: int
    offset: int

    @property
    def order_key(self) -> tuple[tuple[int, ...], tuple[int, ...], int, int, int]:
        return (
            parse_lsn(self.commit_lsn),
            parse_lsn(self.change_lsn),
            self.source_ts_ms,
            self.partition,
            self.offset,
        )


def parse_lsn(value: str | None) -> tuple[int, ...]:
    """Return a comparable tuple for SQL Server LSN strings like 0000002e:..."""
    if not value:
        return (0,)
    out: list[int] = []
    for part in value.split(":"):
        out.append(int(part, 16))
    return tuple(out)


def debezium_decimal(value: str | None, scale: int = 2) -> Decimal | None:
    """Decode Kafka Connect JSON Decimal: base64 signed big-endian unscaled int."""
    if value is None:
        return None
    raw = base64.b64decode(value)
    unscaled = int.from_bytes(raw, byteorder="big", signed=True)
    return Decimal(unscaled).scaleb(-scale)


def ns_timestamp(value: int | None) -> dt.datetime | None:
    """Convert Debezium NanoTimestamp (ns since epoch) to naive UTC timestamp(6)."""
    if value is None:
        return None
    return dt.datetime.fromtimestamp(value / 1_000_000_000, UTC).replace(tzinfo=None)


def parse_event(raw_value: str | bytes | None, topic: str, partition: int, offset: int) -> ChangeEvent | None:
    """Parse one Kafka record.

    Tombstones have a null value and are intentionally ignored. Deletes are the
    preceding op=d envelope, whose `before` image carries the primary key.
    """
    if raw_value is None:
        return None
    if isinstance(raw_value, bytes):
        raw_value = raw_value.decode("utf-8")
    doc = json.loads(raw_value)
    payload = doc.get("payload") or {}
    op = payload.get("op")
    if op not in {"c", "u", "d", "r"}:
        return None
    source = payload.get("source") or {}
    table = source.get("table") or topic.rsplit(".", 1)[-1]
    before = payload.get("before")
    after = payload.get("after")
    body = before if op == "d" else after
    if not body:
        return None
    pk_col = "probe_id" if table == "probe" else "order_id"
    return ChangeEvent(
        table=table,
        pk=int(body[pk_col]),
        op=op,
        after=after,
        before=before,
        source_ts_ms=int(source.get("ts_ms") or payload.get("ts_ms") or 0),
        commit_lsn=source.get("commit_lsn") or "",
        change_lsn=source.get("change_lsn") or "",
        topic=topic,
        partition=int(partition),
        offset=int(offset),
    )


def dedupe_latest(events: Iterable[ChangeEvent]) -> list[ChangeEvent]:
    """Keep the latest event per table + primary key within a micro-batch."""
    latest: dict[tuple[str, int], ChangeEvent] = {}
    for event in events:
        key = (event.table, event.pk)
        if key not in latest or event.order_key >= latest[key].order_key:
            latest[key] = event
    return sorted(latest.values(), key=lambda e: (e.topic, e.partition, e.offset))


def probe_values(row: dict[str, Any]) -> tuple[Any, ...]:
    return (
        int(row["probe_id"]),
        row["run_id"],
        int(row["op_seq"]),
        ns_timestamp(row["client_sent_utc"]),
        ns_timestamp(row["db_commit_utc"]),
        row.get("payload"),
    )


def order_values(row: dict[str, Any]) -> tuple[Any, ...]:
    return (
        int(row["order_id"]),
        int(row["customer_id"]),
        row["status"],
        debezium_decimal(row["amount"], 2),
        row.get("note"),
        int(row["version"]),
        ns_timestamp(row["updated_utc"]),
    )


PROBE_UPSERT_SQL = """
INSERT INTO bench.probe (probe_id, run_id, op_seq, client_sent_utc, db_commit_utc, payload)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (probe_id) DO UPDATE SET
  run_id = EXCLUDED.run_id,
  op_seq = EXCLUDED.op_seq,
  client_sent_utc = EXCLUDED.client_sent_utc,
  db_commit_utc = EXCLUDED.db_commit_utc,
  payload = EXCLUDED.payload
"""

ORDERS_UPSERT_SQL = """
INSERT INTO bench.orders (order_id, customer_id, status, amount, note, version, updated_utc)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (order_id) DO UPDATE SET
  customer_id = EXCLUDED.customer_id,
  status = EXCLUDED.status,
  amount = EXCLUDED.amount,
  note = EXCLUDED.note,
  version = EXCLUDED.version,
  updated_utc = EXCLUDED.updated_utc
"""

