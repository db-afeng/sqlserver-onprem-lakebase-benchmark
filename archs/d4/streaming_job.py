#!/usr/bin/env python3
"""D4 Spark Structured Streaming job.

Reads the shared Debezium/MSK topics, appends raw records to a Delta bronze
table, then applies the latest per-key event in each micro-batch to Lakebase in
one PostgreSQL transaction.
"""

from __future__ import annotations

import json
import os
import pathlib
import time
import argparse
from typing import Any

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from d4_logic import (
    ORDERS_UPSERT_SQL,
    PROBE_UPSERT_SQL,
    dedupe_latest,
    order_values,
    parse_event,
    probe_values,
)


CATALOG = "lakebase_sqlserver_catalog"
SCHEMA = "sqllb_d4"
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_events"
CHECKPOINT_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints/stream"
STATUS_DIR = pathlib.Path(f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints/status")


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
    STATUS_DIR.mkdir(parents=True, exist_ok=True)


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


def apply_events(conn: psycopg.Connection, events) -> dict[str, int]:
    counts = {"probe_upserts": 0, "probe_deletes": 0, "orders_upserts": 0, "orders_deletes": 0}
    with conn.transaction():
        with conn.cursor() as cur:
            for event in events:
                if event.table == "probe":
                    if event.op == "d":
                        cur.execute("DELETE FROM bench.probe WHERE probe_id = %s", (event.pk,))
                        counts["probe_deletes"] += 1
                    else:
                        cur.execute(PROBE_UPSERT_SQL, probe_values(event.after or {}))
                        counts["probe_upserts"] += 1
                elif event.table == "orders":
                    if event.op == "d":
                        cur.execute("DELETE FROM bench.orders WHERE order_id = %s", (event.pk,))
                        counts["orders_deletes"] += 1
                    else:
                        cur.execute(ORDERS_UPSERT_SQL, order_values(event.after or {}))
                        counts["orders_upserts"] += 1
    return counts


def write_status(batch_id: int, raw_rows: int, deduped_rows: int, counts: dict[str, int]) -> None:
    payload = {
        "arch": "d4",
        "batch_id": batch_id,
        "raw_rows": raw_rows,
        "deduped_rows": deduped_rows,
        "counts": counts,
        "updated_epoch_ms": int(time.time() * 1000),
    }
    tmp = STATUS_DIR / "status.json.tmp"
    final = STATUS_DIR / "status.json"
    tmp.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    tmp.replace(final)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--trigger", default=env("D4_TRIGGER", "1 second"))
    parser.add_argument("--bootstrap", default=os.environ.get("D4_BOOTSTRAP_SERVERS"))
    parser.add_argument("--topics", default=os.environ.get("D4_TOPICS"))
    parser.add_argument("--secret-scope", default=env("D4_SECRET_SCOPE", "sqllb-bench"))
    parser.add_argument("--secret-key", default=env("D4_SECRET_KEY", "lakebase-d4"))
    args = parser.parse_args()
    os.environ["D4_SECRET_SCOPE"] = args.secret_scope
    os.environ["D4_SECRET_KEY"] = args.secret_key
    trigger = args.trigger
    spark = SparkSession.builder.appName("sqllb-d4-microbatch").getOrCreate()
    ensure_uc(spark)
    meta = secret_json(spark)
    bootstrap = args.bootstrap or env("D4_BOOTSTRAP_SERVERS")
    topics = args.topics or env("D4_TOPICS")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topics)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "AWS_MSK_IAM")
        .option(
            "kafka.sasl.jaas.config",
            "shadedmskiam.software.amazon.msk.auth.iam.IAMLoginModule required;",
        )
        .option(
            "kafka.sasl.client.callback.handler.class",
            "shadedmskiam.software.amazon.msk.auth.iam.IAMClientCallbackHandler",
        )
        .load()
    )

    records = kafka_df.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("key_json"),
        F.col("value").cast("string").alias("value_json"),
    )

    def foreach_batch(batch_df: DataFrame, batch_id: int) -> None:
        bronze = (
            batch_df.withColumn("batch_id", F.lit(batch_id))
            .withColumn("ingested_at", F.current_timestamp())
        )
        bronze.write.format("delta").mode("append").saveAsTable(BRONZE_TABLE)

        rows = batch_df.select("topic", "partition", "offset", "value_json").collect()
        parsed = [
            event
            for row in rows
            if (
                event := parse_event(
                    row["value_json"],
                    row["topic"],
                    int(row["partition"]),
                    int(row["offset"]),
                )
            )
            is not None
        ]
        latest = dedupe_latest(parsed)
        with pg_connect(meta) as conn:
            counts = apply_events(conn, latest)
        write_status(batch_id, len(rows), len(latest), counts)

    query = (
        records.writeStream.foreachBatch(foreach_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime=trigger)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()

