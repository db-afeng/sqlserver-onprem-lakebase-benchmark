#!/usr/bin/env python3
"""D4 Spark Structured Streaming job."""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import threading
import time
import uuid
from typing import Any

import psycopg
from d4_logic import (
    ORDERS_DELETE_SQL,
    ORDERS_UPSERT_SQL,
    PROBE_DELETE_SQL,
    PROBE_UPSERT_SQL,
    bronze_txn_options,
    dedupe_latest,
    order_values,
    parse_event,
    probe_values,
)
from pg_connection import ConnectionHolder
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

CATALOG = "lakebase_sqlserver_catalog"
SCHEMA = "sqllb_d4"
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_events"
CHECKPOINT_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints/stream"
STATUS_DIR = pathlib.Path(f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints/status")
HEARTBEAT_FILE = STATUS_DIR / "heartbeat.json"
LAST_BATCH_FILE = STATUS_DIR / "last_batch.json"
CONTROL_DIR = pathlib.Path(f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints/control")
PAUSE_FILE = CONTROL_DIR / "pause"
BRONZE_TXN_APP_ID = "sqllb-d4-bronze-v1"
APPLY_STATE: dict[str, Any] = {"in_retry": False, "attempt": 0}
LAST_BATCH_STATE: dict[str, Any] | None = None
LAST_BATCH_LOCK = threading.Lock()
PG_HOLDER: ConnectionHolder[psycopg.Connection] | None = None
WARM = False


def env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"missing required environment variable {name}")
    return value


def secret_json(spark: SparkSession) -> dict[str, Any]:
    scope = env("D4_SECRET_SCOPE", "sqllb-bench")
    key = env("D4_SECRET_KEY", "lakebase-d4")
    raw = spark._jvm.com.databricks.dbutils_v1.DBUtilsHolder.dbutils().secrets().get(scope, key)
    return json.loads(raw)


def ensure_uc(spark: SparkSession) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.checkpoints")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.cluster_logs")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
          topic STRING,
          partition INT,
          offset BIGINT,
          kafka_timestamp TIMESTAMP,
          key_json STRING,
          value_json STRING,
          batch_id BIGINT,
          ingested_at TIMESTAMP
        )
        USING DELTA
        """
    )
    spark.sql(
        f"""
        ALTER TABLE {BRONZE_TABLE} SET TBLPROPERTIES (
          'delta.autoOptimize.autoCompact' = 'false',
          'delta.autoOptimize.optimizeWrite' = 'false'
        )
        """
    )
    STATUS_DIR.mkdir(parents=True, exist_ok=True)
    CONTROL_DIR.mkdir(parents=True, exist_ok=True)


def pg_connect(meta: dict[str, Any]) -> psycopg.Connection:
    return psycopg.connect(
        host=meta["host"],
        port=int(meta.get("port", 5432)),
        dbname=meta.get("database", "databricks_postgres"),
        user=meta.get("username", "bench_apply"),
        password=meta["password"],
        sslmode="require",
        application_name="sqllb-d4-spark-foreachbatch",
        connect_timeout=60,
    )


def pg_idle_close_s() -> float:
    try:
        return float(os.environ.get("D4_PG_IDLE_CLOSE_S", "45"))
    except ValueError:
        return 45.0


def configure_pg_holder(meta: dict[str, Any]) -> None:
    global PG_HOLDER
    PG_HOLDER = ConnectionHolder(lambda: pg_connect(meta), idle_close_s=pg_idle_close_s())


def pg_holder() -> ConnectionHolder[psycopg.Connection]:
    if PG_HOLDER is None:
        raise RuntimeError("PG connection holder is not configured")
    return PG_HOLDER


def close_idle_pg_connection() -> None:
    if PG_HOLDER is not None:
        PG_HOLDER.close_idle()


def close_pg_connection_on_pause() -> None:
    if PG_HOLDER is not None:
        PG_HOLDER.request_close()


def apply_events(conn: psycopg.Connection, events) -> dict[str, int]:
    counts = {"probe_upserts": 0, "probe_deletes": 0, "orders_upserts": 0, "orders_deletes": 0}
    probe_upserts = [probe_values(e.after or {}) for e in events if e.table == "probe" and e.op != "d"]
    order_upserts = [order_values(e.after or {}) for e in events if e.table == "orders" and e.op != "d"]
    probe_deletes = [(e.pk,) for e in events if e.table == "probe" and e.op == "d"]
    order_deletes = [(e.pk,) for e in events if e.table == "orders" and e.op == "d"]
    with conn.transaction(), conn.cursor() as cur:
        if probe_upserts:
            cur.executemany(PROBE_UPSERT_SQL, probe_upserts)
            counts["probe_upserts"] = len(probe_upserts)
        if order_upserts:
            cur.executemany(ORDERS_UPSERT_SQL, order_upserts)
            counts["orders_upserts"] = len(order_upserts)
        if probe_deletes:
            cur.executemany(PROBE_DELETE_SQL, probe_deletes)
            counts["probe_deletes"] = len(probe_deletes)
        if order_deletes:
            cur.executemany(ORDERS_DELETE_SQL, order_deletes)
            counts["orders_deletes"] = len(order_deletes)
    return counts


def apply_with_retry(meta: dict[str, Any], events, attempts: int = 6) -> dict[str, int]:
    delay = 2.0
    immediate_fresh_retry = False
    attempt = 1
    APPLY_STATE.update({"in_retry": False, "attempt": 0})
    if PG_HOLDER is None:
        configure_pg_holder(meta)
    if not events:
        close_idle_pg_connection()
        return {"probe_upserts": 0, "probe_deletes": 0, "orders_upserts": 0, "orders_deletes": 0}
    while attempt <= attempts:
        lease = None
        try:
            APPLY_STATE.update({"in_retry": attempt > 1, "attempt": attempt})
            lease = pg_holder().checkout()
            result = apply_events(lease.conn, events)
            pg_holder().release(lease)
            APPLY_STATE.update({"in_retry": False, "attempt": 0})
            return result
        except Exception:
            reused = bool(lease and lease.reused)
            if lease is not None:
                pg_holder().discard(lease)
            APPLY_STATE.update({"in_retry": True, "attempt": attempt})
            if reused and not immediate_fresh_retry:
                immediate_fresh_retry = True
                continue
            if attempt == attempts:
                raise
            time.sleep(delay)
            delay = min(delay * 2, 30)
            attempt += 1
    raise RuntimeError("unreachable")


def write_json(path: pathlib.Path, payload: dict[str, Any]) -> None:
    try:
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
        tmp.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
        tmp.replace(path)
    except Exception:  # noqa: BLE001, S110 - status files must not kill the stream.
        # Status files are observability/control hints; FUSE hiccups must not kill the stream.
        pass


def set_last_batch(batch_id: int, raw_rows: int, deduped_rows: int, ignored_rows: int, counts: dict[str, int], phase_ms: dict[str, int]) -> None:
    global LAST_BATCH_STATE
    payload = {
        "arch": "d4",
        "batch_id": batch_id,
        "raw_rows": raw_rows,
        "deduped_rows": deduped_rows,
        "ignored_rows": ignored_rows,
        "counts": counts,
        "phase_ms": phase_ms,
        "updated_epoch_ms": int(time.time() * 1000),
    }
    with LAST_BATCH_LOCK:
        LAST_BATCH_STATE = payload


def flush_last_batch() -> None:
    with LAST_BATCH_LOCK:
        payload = dict(LAST_BATCH_STATE) if LAST_BATCH_STATE else None
    if payload:
        write_json(LAST_BATCH_FILE, payload)


def write_heartbeat(query, trigger: str) -> None:
    progress = query.lastProgress or {}
    progress = json.loads(json.dumps(progress, default=str))
    write_json(
        HEARTBEAT_FILE,
        {
            "arch": "d4",
            "query_id": str(query.id),
            "run_id": str(query.runId),
            "isActive": bool(query.isActive),
            "lastProgress_timestamp": progress.get("timestamp"),
            "lastProgress": progress,
            "heartbeat_epoch_ms": int(time.time() * 1000),
            "trigger": trigger,
            "warm": WARM,
            "paused": PAUSE_FILE.exists(),
            "apply_retry": dict(APPLY_STATE),
        },
    )


def kafka_auth_options(bootstrap: str) -> dict[str, str]:
    return {
        "kafka.bootstrap.servers": bootstrap,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "AWS_MSK_IAM",
        "kafka.sasl.jaas.config": "shadedmskiam.software.amazon.msk.auth.iam.IAMLoginModule required;",
        "kafka.sasl.client.callback.handler.class": "shadedmskiam.software.amazon.msk.auth.iam.IAMClientCallbackHandler",
    }


def warm_up_once(spark: SparkSession, meta: dict[str, Any], bootstrap: str, topics: str) -> None:
    with pg_connect(meta) as conn, conn.cursor() as cur:
        cur.execute("SELECT 1")
        cur.fetchone()
    spark.table(BRONZE_TABLE).limit(1).count()
    reader = spark.read.format("kafka").option("subscribe", topics).option("startingOffsets", "earliest").option("endingOffsets", "latest")
    for key, value in kafka_auth_options(bootstrap).items():
        reader = reader.option(key, value)
    reader.load().limit(1).count()


def warm_up(spark: SparkSession, meta: dict[str, Any], bootstrap: str, topics: str, attempts: int = 3) -> None:
    global WARM
    WARM = False
    delay = 2.0
    for attempt in range(1, attempts + 1):
        try:
            warm_up_once(spark, meta, bootstrap, topics)
            WARM = True
            return
        except Exception:
            if attempt == attempts:
                raise
            time.sleep(delay)
            delay = min(delay * 2, 30)


def append_bronze(bronze: DataFrame, batch_id: int) -> None:
    writer = bronze.write.format("delta").mode("append")
    for key, value in bronze_txn_options(batch_id, BRONZE_TXN_APP_ID).items():
        writer = writer.option(key, value)
    writer.saveAsTable(BRONZE_TABLE)


def run_query(records: DataFrame, spark: SparkSession, meta: dict[str, Any], trigger: str):
    def foreach_batch(batch_df: DataFrame, batch_id: int) -> None:
        phase_ms: dict[str, int] = {}

        def mark(name: str, started: float) -> None:
            phase_ms[name] = int((time.perf_counter() - started) * 1000)

        cached = batch_df.persist()
        try:
            started = time.perf_counter()
            rows = cached.select("topic", "partition", "offset", "key_json", "value_json").collect()
            mark("collect", started)
            started = time.perf_counter()
            parsed = []
            ignored = 0
            for row in rows:
                event = parse_event(row["value_json"], row["topic"], int(row["partition"]), int(row["offset"]), row["key_json"])
                if event is None:
                    ignored += 1
                else:
                    parsed.append(event)
            latest = dedupe_latest(parsed)
            mark("parse", started)
            started = time.perf_counter()
            counts = apply_with_retry(meta, latest)
            mark("pg_apply", started)
            started = time.perf_counter()
            bronze = cached.withColumn("batch_id", F.lit(batch_id)).withColumn("ingested_at", F.current_timestamp())
            append_bronze(bronze, batch_id)
            mark("bronze", started)
            started = time.perf_counter()
            mark("status", started)
            set_last_batch(batch_id, len(rows), len(latest), ignored, counts, phase_ms)
        finally:
            cached.unpersist()

    return (
        records.writeStream.foreachBatch(foreach_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime=trigger)
        .start()
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--trigger", default=env("D4_TRIGGER", "1 second"))
    parser.add_argument("--bootstrap", default=os.environ.get("D4_BOOTSTRAP_SERVERS"))
    parser.add_argument("--topics", default=os.environ.get("D4_TOPICS"))
    parser.add_argument("--secret-scope", default=env("D4_SECRET_SCOPE", "sqllb-bench"))
    parser.add_argument("--secret-key", default=env("D4_SECRET_KEY", "lakebase-d4"))
    parser.add_argument("--max-query-restarts", type=int, default=3)
    args = parser.parse_args()
    os.environ["D4_SECRET_SCOPE"] = args.secret_scope
    os.environ["D4_SECRET_KEY"] = args.secret_key
    spark = SparkSession.builder.appName("sqllb-d4-microbatch").getOrCreate()
    ensure_uc(spark)
    meta = secret_json(spark)
    configure_pg_holder(meta)
    bootstrap = args.bootstrap or env("D4_BOOTSTRAP_SERVERS")
    topics = args.topics or env("D4_TOPICS")

    stream_reader = spark.readStream.format("kafka").option("subscribe", topics).option("startingOffsets", "earliest").option("failOnDataLoss", "false")
    for key, value in kafka_auth_options(bootstrap).items():
        stream_reader = stream_reader.option(key, value)
    kafka_df = stream_reader.load()
    records = kafka_df.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("key_json"),
        F.col("value").cast("string").alias("value_json"),
    )

    restarts = 0
    last_failure = 0.0
    query = None
    warm_up(spark, meta, bootstrap, topics)
    while True:
        if query is None and not PAUSE_FILE.exists():
            query = run_query(records, spark, meta, args.trigger)
        if query is not None and PAUSE_FILE.exists():
            try:
                query.stop()
            finally:
                query = None
        if query is None:
            close_pg_connection_on_pause()
            flush_last_batch()
            write_json(HEARTBEAT_FILE, {"arch": "d4", "isActive": False, "paused": True, "warm": WARM, "heartbeat_epoch_ms": int(time.time() * 1000), "trigger": args.trigger})
            time.sleep(5)
            continue
        try:
            if query.isActive:
                close_idle_pg_connection()
                flush_last_batch()
                write_heartbeat(query, args.trigger)
                if last_failure and time.time() - last_failure > 600:
                    restarts = 0
                time.sleep(5)
                continue
            exc = query.exception()
            if exc is None:
                query = None
                continue
            raise RuntimeError(str(exc))
        except Exception:
            try:
                query.stop()
            except Exception:  # noqa: BLE001, S110 - stopping a failed query is best effort.
                pass
            query = None
            now = time.time()
            if last_failure and now - last_failure > 600:
                restarts = 0
            last_failure = now
            restarts += 1
            if restarts > args.max_query_restarts:
                raise
            time.sleep(min(10 * restarts, 30))


if __name__ == "__main__":
    main()
