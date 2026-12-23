"""At-least-once replay test for D5: re-send real, already-applied landing events through Zerobus.

  replay_test.py ORDER_ID[:OP] ...    e.g. 9799978051:c 9799959301:c

For each ORDER_ID it reads the stored landing_orders event(s) with that cdc_op (default 'c'),
re-ingests them byte-for-byte equivalent via the Zerobus SDK (same LSNs, so the same AUTO CDC
sequence), waits, and checks that the Lakebase row is unchanged (an older replayed event,
including an insert replayed after a delete, must lose to the newer one).
Env: DATABRICKS_SP_CLIENT_ID/SECRET, LAKEBASE_D5_HOST/PROBE_USER/PROBE_PASSWORD.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import smoke
import zerobus_synthetic as zs
from databricks.sdk import WorkspaceClient
from zerobus.sdk.sync import ZerobusSdk

LANDING = "lakebase_sqlserver_catalog.sqllb_d5.landing_orders"


def lakebase_row(pg, key: int):
    return pg.execute("SELECT order_id, status, amount::text, version FROM bench.orders WHERE order_id = %s", (key,)).fetchone()


def main() -> int:
    specs = [(int(a.split(":")[0]), (a.split(":") + ["c"])[1]) for a in sys.argv[1:]]
    w = WorkspaceClient(profile=smoke.DBX_PROFILE)
    pg = smoke.lakebase()
    before = {k: lakebase_row(pg, k) for k, _ in specs}
    events = []
    for key, op in specs:
        rows = smoke.dbsql(
            w,
            f"""SELECT to_json(named_struct(
            'order_id', order_id, 'customer_id', customer_id, 'status', status, 'amount', cast(amount AS STRING),
            'note', note, 'version', version, 'updated_utc', unix_micros(cast(updated_utc AS TIMESTAMP)),
            '__deleted', __deleted, 'cdc_op', cdc_op, 'cdc_source_ts_ms', cdc_source_ts_ms,
            'cdc_source_commit_lsn', cdc_source_commit_lsn, 'cdc_source_change_lsn', cdc_source_change_lsn,
            'cdc_source_event_serial_no', cdc_source_event_serial_no, 'cdc_ts_ms', cdc_ts_ms))
            FROM {LANDING} WHERE order_id = {key} AND cdc_op = '{op}'""",
        )
        events += [json.loads(r[0]) for r in rows]
    sdk = ZerobusSdk(zs.ENDPOINT, zs.WORKSPACE_URL)
    res = zs.send(sdk, LANDING, events)
    print(
        json.dumps(
            {
                "replayed": len(events),
                "zerobus": {k: res[k] for k in ("records", "errors", "ingest_to_durable_ms")},
                "events": [{k: e[k] for k in ("order_id", "cdc_op", "version", "cdc_source_commit_lsn")} for e in events],
            }
        )
    )
    # Long enough for landing (~5 s) + AUTO CDC (~10 s) + sync (~5 s), with margin.
    time.sleep(60)
    after = {k: lakebase_row(pg, k) for k, _ in specs}
    ok = before == after
    print(
        json.dumps(
            {
                "unchanged": ok,
                "before": {k: list(v) if v else None for k, v in before.items()},
                "after": {k: list(v) if v else None for k, v in after.items()},
            }
        )
    )
    return 0 if ok and not res["errors"] else 1


if __name__ == "__main__":
    sys.exit(main())
