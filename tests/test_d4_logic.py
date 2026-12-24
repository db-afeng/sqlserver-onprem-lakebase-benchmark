from __future__ import annotations

import base64
import json
import unittest
from decimal import Decimal

from archs.d4.d4_logic import (
    bronze_txn_options,
    debezium_decimal,
    dedupe_latest,
    ns_timestamp,
    order_values,
    parse_event,
)


def decimal_payload(unscaled: int) -> str:
    nbytes = max(1, (unscaled.bit_length() + 8) // 8)
    return base64.b64encode(unscaled.to_bytes(nbytes, "big", signed=True)).decode("ascii")


def envelope(table: str, op: str, row: dict, commit: str, change: str, offset: int) -> str:
    before = row if op == "d" else None
    after = None if op == "d" else row
    return json.dumps(
        {
            "payload": {
                "before": before,
                "after": after,
                "op": op,
                "ts_ms": 1,
                "source": {
                    "table": table,
                    "ts_ms": 1,
                    "commit_lsn": commit,
                    "change_lsn": change,
                },
            }
        }
    )


class D4LogicTest(unittest.TestCase):
    def test_decimal_signed_big_endian(self) -> None:
        self.assertEqual(debezium_decimal(decimal_payload(123456), 2), Decimal("1234.56"))
        self.assertEqual(debezium_decimal(decimal_payload(-1234), 2), Decimal("-12.34"))

    def test_dedupe_keeps_latest_lsn_per_key(self) -> None:
        first = parse_event(
            envelope("probe", "u", {"probe_id": 1, "op_seq": 1}, "0000002e:00000001:0001", "0000002e:00000001:0001", 5),
            "sqllb.bench_cdc.dbo.probe",
            0,
            5,
        )
        latest = parse_event(
            envelope("probe", "d", {"probe_id": 1, "op_seq": 2}, "0000002e:00000002:0001", "0000002e:00000002:0001", 6),
            "sqllb.bench_cdc.dbo.probe",
            0,
            6,
        )
        out = dedupe_latest([latest, first])
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0].op, "d")
        self.assertEqual(out[0].pk, 1)

    def test_order_values_decode_amount_and_timestamp(self) -> None:
        row = {
            "order_id": 7,
            "customer_id": 42,
            "status": "new",
            "amount": decimal_payload(999),
            "note": None,
            "version": 1,
            "updated_utc": 1_609_459_200_123_456_000,
        }
        values = order_values(row)
        self.assertEqual(values[3], Decimal("9.99"))
        self.assertEqual(values[6].isoformat(), "2021-01-01T00:00:00.123456")

    def test_ns_timestamp_rounds_half_up_below_boundary(self) -> None:
        self.assertEqual(ns_timestamp(1_609_459_200_499_999_499).isoformat(), "2021-01-01T00:00:00.499999")

    def test_ns_timestamp_rounds_100ns_step_down(self) -> None:
        self.assertEqual(ns_timestamp(1_609_459_200_499_999_400).isoformat(), "2021-01-01T00:00:00.499999")

    def test_ns_timestamp_rounds_half_up_at_boundary(self) -> None:
        self.assertEqual(ns_timestamp(1_609_459_200_499_999_500).isoformat(), "2021-01-01T00:00:00.500000")

    def test_ns_timestamp_rounds_100ns_step_up(self) -> None:
        self.assertEqual(ns_timestamp(1_609_459_200_500_000_500).isoformat(), "2021-01-01T00:00:00.500001")

    def test_ns_timestamp_carries_to_next_second(self) -> None:
        self.assertEqual(ns_timestamp(1_609_459_200_999_999_500).isoformat(), "2021-01-01T00:00:01")

    def test_ns_timestamp_carries_to_next_day(self) -> None:
        self.assertEqual(ns_timestamp(1_609_545_599_999_999_500).isoformat(), "2021-01-02T00:00:00")

    def test_ns_timestamp_handles_pre_epoch_values(self) -> None:
        self.assertEqual(ns_timestamp(-1_000_000_000).isoformat(), "1969-12-31T23:59:59")

    def test_ns_timestamp_handles_pre_epoch_negative_remainder(self) -> None:
        self.assertEqual(ns_timestamp(-1_000_000_600).isoformat(), "1969-12-31T23:59:58.999999")

    def test_delete_with_null_before_falls_back_to_kafka_key(self) -> None:
        raw_value = json.dumps(
            {
                "payload": {
                    "before": None,
                    "after": None,
                    "op": "d",
                    "source": {"table": "orders", "ts_ms": 1, "commit_lsn": "1:1:1", "change_lsn": "1:1:1"},
                }
            }
        )
        raw_key = json.dumps({"payload": {"order_id": 99}})
        event = parse_event(raw_value, "sqllb.bench_cdc.dbo.orders", 2, 10, raw_key)
        self.assertIsNotNone(event)
        self.assertEqual(event.pk, 99)
        self.assertEqual(event.op, "d")

    def test_bronze_txn_options_use_stable_app_id_and_batch_version(self) -> None:
        self.assertEqual(
            bronze_txn_options(42, "test-app"),
            {"txnAppId": "test-app", "txnVersion": "42"},
        )


if __name__ == "__main__":
    unittest.main()

