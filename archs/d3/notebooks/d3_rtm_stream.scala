// Databricks notebook source
// MAGIC %md
// MAGIC # D3: Debezium (MSK) -> Spark Real-Time Mode -> Lakebase
// MAGIC
// MAGIC Two RTM queries (one per capture topic): `sqllb.bench_cdc.dbo.probe` (1 partition) -> `bench.probe`,
// MAGIC `sqllb.bench_cdc.dbo.orders` (3 partitions) -> `bench.orders` in Lakebase project `sqllb-d3`.
// MAGIC
// MAGIC * `sink_mode=foreach` (default, the D3 path): a Scala `ForeachWriter` applies Debezium `c`/`u`/`r` as
// MAGIC   `INSERT ... ON CONFLICT DO UPDATE` and `d` as `DELETE ... WHERE <pk>`, as native PG role `bench_apply`.
// MAGIC * `sink_mode=native`: the built-in `format("postgresql")` Lakebase sink (OAuth as the run-as identity).
// MAGIC   It can only insert/upsert, so `op=d` events are dropped and deleted rows stay in Lakebase.
// MAGIC
// MAGIC Control: the driver loop polls `<control_dir>/desired` (`run` | `pause` | `stop`) every second and writes
// MAGIC `<control_dir>/status.json` (archs/d3/control.sh reads both). Source: archs/d3/notebooks/d3_rtm_stream.scala.

// COMMAND ----------

package sqllb.d3

import java.sql.{Connection, DriverManager, PreparedStatement, SQLException}
import java.util.Properties

import org.apache.spark.sql.{ForeachWriter, Row}

/** A Lakebase target table. `cols` are all columns (keys included) in the order they follow the
  * metadata columns (op, kafka_ts, src_ts_ms) in the streamed rows. */
case class TableSpec(table: String, keys: Seq[String], cols: Seq[String]) {
  require(keys.nonEmpty && keys.forall(cols.contains), s"bad keys for $table")
  private val nonKeys = cols.filterNot(keys.contains)
  def upsertSql: String =
    s"INSERT INTO $table (${cols.mkString(", ")}) VALUES (${cols.map(_ => "?").mkString(", ")}) " +
      s"ON CONFLICT (${keys.mkString(", ")}) DO UPDATE SET " + nonKeys.map(c => s"$c = EXCLUDED.$c").mkString(", ")
  def deleteSql: String = s"DELETE FROM $table WHERE " + keys.map(k => s"$k = ?").mkString(" AND ")
  val keyIdx: Seq[Int] = keys.map(cols.indexOf(_))
}

case class WriterConf(
    jdbcUrl: String,
    user: String,
    password: String,
    spec: TableSpec,
    maxBatch: Int = 2000, // backpressure bound and max rows per transaction
    lingerMs: Long = 0L, // 0 = flush as soon as the previous flush is done (group commit)
    maxRetries: Int = 8, // transient JDBC errors: reconnect + retry with backoff
    logHops: Boolean = false, // per-row "SQLLB_D3_HOP {...}" lines on executor stdout (smoke diagnostics)
    statsEveryMs: Long = 60000L,
    appName: String = "sqllb-d3")

/** One coalesced change: the last Debezium event seen for a key since the previous flush. */
final case class Change(op: String, kafkaTsMs: Long, srcTsMs: Long, values: Array[AnyRef])

object Codec {

  /** org.apache.kafka.connect.data.Decimal in JSON: base64 of the big-endian two's-complement unscaled value. */
  def decimal(b64: String, scale: Int): java.math.BigDecimal =
    if (b64 == null) null
    else new java.math.BigDecimal(new java.math.BigInteger(java.util.Base64.getDecoder.decode(b64)), scale)

  def decimal2(b64: String): java.math.BigDecimal = decimal(b64, 2)
}

/** RTM-compatible Lakebase CDC sink: upserts and deletes by primary key, in Kafka partition order.
  *
  * process() only buffers (coalescing per key: the last event wins, which preserves the final state because
  * Kafka orders events per key). A per-task flusher thread writes whatever is buffered as soon as the previous
  * write finished, in one transaction (deletes + upserts via JDBC batches), so an idle stream writes each change
  * immediately and a busy one batches naturally (batch = arrival rate x write time). RTM calls close() at the end
  * of every long-running batch: it drains the buffer before returning, so a committed epoch implies the rows are
  * in Lakebase. Delivery is at-least-once (replays after a restart re-apply idempotent upserts/deletes).
  */
final class LakebaseCdcWriter(conf: WriterConf) extends ForeachWriter[Row] {
  private val Meta = 3 // op, kafka_ts, src_ts_ms precede the table columns

  @transient private var conn: Connection = _
  @transient private var ups: PreparedStatement = _
  @transient private var del: PreparedStatement = _
  @transient private var pending: java.util.LinkedHashMap[Seq[Any], Change] = _
  @transient private var lock: Object = _
  @transient @volatile private var failure: Throwable = _
  @transient @volatile private var stopping: Boolean = false
  @transient @volatile private var aborted: Boolean = false
  @transient private var flusher: Thread = _
  @transient private var partition: Long = -1L
  @transient private var epoch: Long = -1L
  // stats (flusher thread only)
  @transient private var nFlush, nUpsert, nDelete, nRetry, maxBatchSeen, lastHopMs, maxHopMs: Long = 0L
  @transient private var lastStatsAt: Long = 0L

  override def open(partitionId: Long, epochId: Long): Boolean = {
    partition = partitionId
    epoch = epochId
    lock = new Object
    pending = new java.util.LinkedHashMap[Seq[Any], Change]()
    failure = null
    stopping = false
    aborted = false
    nFlush = 0; nUpsert = 0; nDelete = 0; nRetry = 0; maxBatchSeen = 0; lastHopMs = 0; maxHopMs = 0
    lastStatsAt = System.currentTimeMillis
    connect()
    flusher = new Thread(() => runFlusher(), s"sqllb-d3-flusher-${conf.spec.table}-p$partitionId-e$epochId")
    flusher.setDaemon(true)
    flusher.start()
    true
  }

  override def process(row: Row): Unit = {
    val f = failure
    if (f != null) throw new RuntimeException(s"Lakebase writer for ${conf.spec.table} failed", f)
    val op = row.getString(0)
    val kts = if (row.isNullAt(1)) 0L else row.getTimestamp(1).getTime
    val sts = if (row.isNullAt(2)) 0L else row.getLong(2)
    val values = new Array[AnyRef](conf.spec.cols.size)
    var i = 0
    while (i < values.length) { values(i) = row.get(Meta + i).asInstanceOf[AnyRef]; i += 1 }
    val key: Seq[Any] = conf.spec.keyIdx.map(values(_))
    val c = Change(op, kts, sts, values)
    lock.synchronized {
      while (pending.size >= conf.maxBatch && failure == null) lock.wait(100)
      pending.put(key, c)
      lock.notifyAll()
    }
  }

  override def close(errorOrNull: Throwable): Unit = {
    // A stopped/cancelled query calls close(error) on an interrupted task thread: don't wait for a drain
    // (the epoch is replayed anyway), and always release the connection (else it leaks until the JVM exits
    // and keeps the Lakebase endpoint from suspending while the queries are paused).
    try {
      if (errorOrNull != null || Thread.currentThread().isInterrupted) aborted = true
      if (lock != null) lock.synchronized { stopping = true; lock.notifyAll() }
      if (flusher != null) {
        if (aborted) flusher.interrupt()
        try flusher.join(if (aborted) 5000L else 600000L)
        catch {
          case _: InterruptedException =>
            aborted = true
            flusher.interrupt()
            Thread.currentThread().interrupt()
        }
      }
    } finally {
      stats("close", force = true)
      closeQuietly()
    }
    val f = failure
    if (errorOrNull == null) {
      if (f != null) throw new RuntimeException(s"Lakebase writer for ${conf.spec.table} failed", f)
      if (flusher != null && flusher.isAlive) throw new RuntimeException(s"Lakebase writer for ${conf.spec.table}: flush timed out")
    }
  }

  private def runFlusher(): Unit = {
    try {
      var done = false
      while (!done) {
        var batch: java.util.LinkedHashMap[Seq[Any], Change] = null
        lock.synchronized {
          while (pending.isEmpty && !stopping) lock.wait(1000)
          if (pending.isEmpty) {
            done = stopping
          } else {
            if (conf.lingerMs > 0 && !stopping) {
              val until = System.currentTimeMillis + conf.lingerMs
              var left = conf.lingerMs
              while (left > 0 && !stopping && pending.size < conf.maxBatch) { lock.wait(left); left = until - System.currentTimeMillis }
            }
            batch = pending
            pending = new java.util.LinkedHashMap[Seq[Any], Change]()
            lock.notifyAll()
          }
        }
        if (batch != null) write(batch)
        stats("periodic", force = false)
      }
    } catch {
      case t: Throwable =>
        failure = t
        if (lock != null) lock.synchronized(lock.notifyAll())
    }
  }

  private def write(batch: java.util.LinkedHashMap[Seq[Any], Change]): Unit = {
    var attempt = 0
    var ok = false
    while (!ok) {
      try {
        if (aborted) throw new InterruptedException(s"writer for ${conf.spec.table} aborted")
        if (conn == null || conn.isClosed) connect()
        val single = batch.size == 1
        conn.setAutoCommit(single) // one change: one round trip; more: one transaction
        var nu, nd = 0
        val it = batch.values.iterator
        while (it.hasNext) {
          val c = it.next()
          if (c.op == "d") {
            var k = 0
            while (k < conf.spec.keyIdx.size) { del.setObject(k + 1, c.values(conf.spec.keyIdx(k))); k += 1 }
            if (single) del.executeUpdate() else del.addBatch()
            nd += 1
          } else {
            var j = 0
            while (j < c.values.length) { ups.setObject(j + 1, c.values(j)); j += 1 }
            if (single) ups.executeUpdate() else ups.addBatch()
            nu += 1
          }
        }
        if (!single) {
          if (nd > 0) del.executeBatch()
          if (nu > 0) ups.executeBatch()
          conn.commit()
        }
        val committed = System.currentTimeMillis
        ok = true
        nFlush += 1; nUpsert += nu; nDelete += nd
        if (batch.size > maxBatchSeen) maxBatchSeen = batch.size
        val vit = batch.entrySet.iterator
        while (vit.hasNext) {
          val e = vit.next()
          val c = e.getValue
          if (c.kafkaTsMs > 0) {
            lastHopMs = committed - c.kafkaTsMs
            if (lastHopMs > maxHopMs) maxHopMs = lastHopMs
          }
          if (conf.logHops)
            println(
              s"""SQLLB_D3_HOP {"table":"${conf.spec.table}","key":"${e.getKey.mkString(",")}","op":"${c.op}",""" +
                s""""kafka_ts_ms":${c.kafkaTsMs},"src_ts_ms":${c.srcTsMs},"commit_ms":$committed,""" +
                s""""hop_ms":${committed - c.kafkaTsMs},"batch":${batch.size},"partition":$partition,"epoch":$epoch}""")
        }
      } catch {
        case e: SQLException if retryable(e) && attempt < conf.maxRetries && !aborted =>
          attempt += 1
          nRetry += 1
          println(s"SQLLB_D3_RETRY table=${conf.spec.table} p=$partition attempt=$attempt state=${e.getSQLState} msg=${e.getMessage}")
          closeQuietly()
          Thread.sleep(math.min(5000L, 100L << math.min(attempt, 6)))
      }
    }
  }

  private def retryable(e: SQLException): Boolean = {
    var cur: Throwable = e
    var hit = false
    while (cur != null && !hit) {
      cur match {
        case s: SQLException =>
          val st = Option(s.getSQLState).getOrElse("")
          hit = st.startsWith("08") || Set("40001", "40P01", "57P01", "57P02", "57P03", "53300", "53400").contains(st) ||
            (st.isEmpty && s.getCause.isInstanceOf[java.io.IOException])
          cur = Option(s.getNextException).getOrElse(s.getCause)
        case io: java.io.IOException => hit = true; cur = null
        case other => cur = other.getCause
      }
    }
    hit
  }

  private def connect(): Unit = {
    Class.forName("org.postgresql.Driver")
    val p = new Properties()
    p.setProperty("user", conf.user)
    p.setProperty("password", conf.password)
    p.setProperty("sslmode", "require")
    p.setProperty("ApplicationName", s"${conf.appName}-${conf.spec.table}-p$partition")
    p.setProperty("tcpKeepAlive", "true")
    p.setProperty("connectTimeout", "30")
    p.setProperty("socketTimeout", "300")
    conn = DriverManager.getConnection(conf.jdbcUrl, p)
    conn.setAutoCommit(false)
    ups = conn.prepareStatement(conf.spec.upsertSql)
    del = conn.prepareStatement(conf.spec.deleteSql)
  }

  private def closeQuietly(): Unit = {
    try { if (conn != null) conn.close() } catch { case _: Throwable => () }
    conn = null; ups = null; del = null
  }

  private def stats(kind: String, force: Boolean): Unit = {
    val now = System.currentTimeMillis
    if (force || now - lastStatsAt >= conf.statsEveryMs) {
      lastStatsAt = now
      println(
        s"""SQLLB_D3_WRITER {"kind":"$kind","table":"${conf.spec.table}","partition":$partition,"epoch":$epoch,""" +
          s""""flushes":$nFlush,"upserts":$nUpsert,"deletes":$nDelete,"retries":$nRetry,"max_batch":$maxBatchSeen,""" +
          s""""last_hop_ms":$lastHopMs,"max_hop_ms":$maxHopMs,"ts_ms":$now}""")
    }
  }
}

// COMMAND ----------

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, NoSuchFileException, Paths}
import java.time.Instant

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types._
import sqllb.d3._

def param(name: String, default: String): String = {
  dbutils.widgets.text(name, default)
  val v = dbutils.widgets.get(name)
  if (v == null || v.trim.isEmpty) default else v.trim
}

val sinkMode = param("sink_mode", "foreach")
require(Set("foreach", "native").contains(sinkMode), s"sink_mode must be foreach|native, got $sinkMode")
val bootstrap = param("bootstrap_servers", "")
require(bootstrap.nonEmpty, "bootstrap_servers is required")
val topicProbe = param("topic_probe", "sqllb.bench_cdc.dbo.probe")
val topicOrders = param("topic_orders", "sqllb.bench_cdc.dbo.orders")
val lbHost = param("lakebase_host", "")
val lbEndpoint = param("lakebase_endpoint", "sqllb-d3.production.primary") // native sink: project.branch.endpoint
val lbDatabase = param("lakebase_database", "databricks_postgres")
val lbSchema = param("lakebase_schema", "bench")
val applyUser = param("apply_user", "bench_apply")
val secretScope = param("secret_scope", "sqllb-bench")
val secretKey = param("secret_key", "lakebase-d3")
val checkpointRoot = param("checkpoint_root", "/Volumes/lakebase_sqlserver_catalog/sqllb_d3/checkpoints/v1")
val controlDir = param("control_dir", "/Volumes/lakebase_sqlserver_catalog/sqllb_d3/ops/control")
val rtBatch = param("rt_batch_duration", "5 minutes")
val startingOffsets = param("starting_offsets", "earliest")
val maxBatch = param("max_batch", "2000").toInt
val lingerMs = param("linger_ms", "0").toLong
val nativeBatchSize = param("native_batchsize", "1000")
val nativeBatchInterval = param("native_batchinterval", "10 milliseconds")
val logHops = param("log_hops", "false").toBoolean
val expectedTasks = param("expected_tasks", "4").toInt
val maxRestarts = param("max_query_restarts", "3").toInt

spark.conf.set("spark.sql.session.timeZone", "UTC")
require(spark.conf.get("spark.databricks.streaming.realTimeMode.enabled", "false") == "true",
  "cluster must set spark.databricks.streaming.realTimeMode.enabled=true")

val kafkaOpts = Map(
  "kafka.bootstrap.servers" -> bootstrap,
  "kafka.security.protocol" -> "SASL_SSL",
  "kafka.sasl.mechanism" -> "AWS_MSK_IAM",
  "kafka.sasl.jaas.config" -> "shadedmskiam.software.amazon.msk.auth.iam.IAMLoginModule required;",
  "kafka.sasl.client.callback.handler.class" -> "shadedmskiam.software.amazon.msk.auth.iam.IAMClientCallbackHandler")

// COMMAND ----------

// Debezium JSON (JsonConverter, schemas.enable=true): {"schema": ..., "payload": {before, after, source, op, ts_ms}}.
def fields(fs: (String, DataType)*): StructType = StructType(fs.map { case (n, t) => StructField(n, t) })
def envelope(row: StructType): StructType = fields(
  "payload" -> fields(
    "before" -> row, "after" -> row,
    "source" -> fields("ts_ms" -> LongType, "commit_lsn" -> StringType, "change_lsn" -> StringType),
    "op" -> StringType, "ts_ms" -> LongType))

// DATETIME2(7) -> io.debezium.time.NanoTimestamp (ns since epoch, UTC wall clock) -> timestamp(6), rounded
// like SQL Server's CAST(... AS datetime2(6)).
def ntz(c: String): Column = expr(s"cast(timestamp_micros((r.$c + 500) div 1000) as timestamp_ntz)").as(c)
val decimal2 = udf(Codec.decimal2 _)

case class TableDef(name: String, topic: String, row: StructType, spec: TableSpec, project: Seq[Column])

val probeDef = TableDef("probe", topicProbe,
  fields("probe_id" -> LongType, "run_id" -> StringType, "op_seq" -> IntegerType, "client_sent_utc" -> LongType,
    "db_commit_utc" -> LongType, "payload" -> StringType),
  TableSpec(s"$lbSchema.probe", Seq("probe_id"), Seq("probe_id", "run_id", "op_seq", "client_sent_utc", "db_commit_utc", "payload")),
  Seq(col("r.probe_id").as("probe_id"), col("r.run_id").as("run_id"), col("r.op_seq").as("op_seq"),
    ntz("client_sent_utc"), ntz("db_commit_utc"), col("r.payload").as("payload")))

val ordersDef = TableDef("orders", topicOrders,
  fields("order_id" -> LongType, "customer_id" -> IntegerType, "status" -> StringType, "amount" -> StringType,
    "note" -> StringType, "version" -> IntegerType, "updated_utc" -> LongType),
  TableSpec(s"$lbSchema.orders", Seq("order_id"), Seq("order_id", "customer_id", "status", "amount", "note", "version", "updated_utc")),
  Seq(col("r.order_id").as("order_id"), col("r.customer_id").as("customer_id"), col("r.status").as("status"),
    decimal2(col("r.amount")).cast(DecimalType(12, 2)).as("amount"), col("r.note").as("note"),
    col("r.version").as("version"), ntz("updated_utc")))

val tables = Seq(probeDef, ordersDef)

/** Debezium change events of one topic as (op, kafka_ts, src_ts_ms, <table columns>). Tombstones are dropped
  * (deletes come from op=d, whose `before` image carries the key). */
def changes(t: TableDef): DataFrame =
  spark.readStream.format("kafka").options(kafkaOpts)
    .option("subscribe", t.topic)
    .option("startingOffsets", startingOffsets)
    .option("failOnDataLoss", "true")
    .option("groupIdPrefix", "sqllb-d3")
    .load()
    .where(col("value").isNotNull)
    .select(col("timestamp").as("kafka_ts"), from_json(col("value").cast("string"), envelope(t.row)).as("e"))
    .select(col("e.payload.op").as("op"), col("kafka_ts"), col("e.payload.source.ts_ms").as("src_ts_ms"),
      when(col("e.payload.op") === "d", col("e.payload.before")).otherwise(col("e.payload.after")).as("r"))
    .where(col("op").isin("c", "u", "d", "r"))
    .select(Seq(col("op"), col("kafka_ts"), col("src_ts_ms")) ++ t.project: _*)

lazy val applyPassword: String = dbutils.secrets.get(secretScope, secretKey)

def startQuery(t: TableDef): StreamingQuery = {
  val df = changes(t)
  val writer = sinkMode match {
    case "foreach" =>
      require(lbHost.nonEmpty, "lakebase_host is required for sink_mode=foreach")
      val wc = WriterConf(s"jdbc:postgresql://$lbHost:5432/$lbDatabase", applyUser, applyPassword, t.spec,
        maxBatch = maxBatch, lingerMs = lingerMs, logHops = logHops)
      df.writeStream.foreach(new LakebaseCdcWriter(wc))
    case "native" =>
      // Upsert-only: the sink has no delete operation (docs list insert/upsert only), so op=d is dropped.
      df.where(col("op") =!= "d").select(t.spec.cols.map(col): _*)
        .writeStream.format("postgresql")
        .option("endpoint", lbEndpoint)
        .option("database", lbDatabase)
        .option("dbtable", t.spec.table)
        .option("upsertkey", t.spec.keys.mkString(","))
        .option("batchsize", nativeBatchSize)
        .option("batchinterval", nativeBatchInterval)
  }
  writer
    .queryName(s"d3-${t.name}-$sinkMode")
    .outputMode("update")
    .option("checkpointLocation", s"$checkpointRoot/$sinkMode/${t.name}")
    .trigger(Trigger.RealTime(rtBatch))
    .start()
}

// COMMAND ----------

// Control loop: desired state from <control_dir>/desired, status to <control_dir>/status.json.
val mapper = new ObjectMapper()
val ctlPath = Paths.get(controlDir, "desired")
val statusPath = Paths.get(controlDir, "status.json")
Files.createDirectories(Paths.get(controlDir))
val ctxTags: Map[String, String] =
  try dbutils.notebook.getContext.tags.filter { case (k, _) => Set("jobId", "jobRunId", "runId", "multitaskParentRunId", "clusterId").contains(k) }
  catch { case _: Throwable => Map.empty }
val notebookStarted = Instant.now()

def desired(): String =
  try new String(Files.readAllBytes(ctlPath), UTF_8).trim.toLowerCase
  catch { case _: NoSuchFileException => "run" }

def activeTasks(): Int = {
  val st = spark.sparkContext.statusTracker
  st.getActiveStageIds.flatMap(st.getStageInfo(_)).map(_.numActiveTasks).sum
}

var queries = Map.empty[String, StreamingQuery]
var restarts = Map.empty[String, Int].withDefaultValue(0)
var lastErrors = Map.empty[String, String]
var state = "starting"
var queriesStarted: Option[Instant] = None
var processingSince: Option[Instant] = None

def writeStatus(desiredNow: String): Unit = {
  val root = mapper.createObjectNode()
  root.put("ts_utc", Instant.now().toString)
  root.put("state", state)
  root.put("desired", desiredNow)
  root.put("sink_mode", sinkMode)
  root.put("rt_batch_duration", rtBatch)
  root.put("checkpoint_root", checkpointRoot)
  root.put("notebook_started_utc", notebookStarted.toString)
  queriesStarted.foreach(t => root.put("queries_started_utc", t.toString))
  processingSince.foreach(t => root.put("processing_since_utc", t.toString))
  val tags = root.putObject("context")
  ctxTags.foreach { case (k, v) => tags.put(k, v) }
  val at = activeTasks()
  root.put("active_tasks", at)
  root.put("expected_tasks", expectedTasks)
  root.put("processing", state == "running" && at >= expectedTasks)
  val qs = root.putArray("queries")
  tables.foreach { t =>
    val o = qs.addObject()
    o.put("table", t.name)
    o.put("restarts", restarts(t.name))
    lastErrors.get(t.name).foreach(e => o.put("last_error", e.take(2000)))
    queries.get(t.name).foreach { q =>
      o.put("name", q.name); o.put("id", q.id.toString); o.put("run_id", q.runId.toString); o.put("active", q.isActive)
      val s = q.status
      o.put("message", s.message); o.put("trigger_active", s.isTriggerActive); o.put("data_available", s.isDataAvailable)
      val lp = q.lastProgress
      if (lp != null) o.set[com.fasterxml.jackson.databind.JsonNode]("last_progress", mapper.readTree(lp.json))
    }
  }
  // In place (one small write): a rename on the UC volume FUSE mount leaves the file missing for a moment.
  // Readers (control.sh) retry on unparsable content.
  Files.write(statusPath, mapper.writeValueAsBytes(root))
}

def stopAll(): Unit = {
  queries.values.foreach(q => try q.stop() catch { case e: Throwable => println(s"stop ${q.name}: $e") })
  queries = Map.empty
  processingSince = None
}

var done = false
try {
  while (!done) {
    val d = desired()
    d match {
      case "stop" =>
        stopAll(); state = "stopped"; done = true
      case "pause" =>
        if (queries.nonEmpty) stopAll()
        state = "paused"
      case _ =>
        tables.foreach { t =>
          val q = queries.get(t.name)
          if (!q.exists(_.isActive)) {
            q.flatMap(_.exception).foreach { e =>
              restarts += t.name -> (restarts(t.name) + 1)
              lastErrors += t.name -> e.toString
              println(s"query ${t.name} failed (restart ${restarts(t.name)}/$maxRestarts): $e")
              if (restarts(t.name) > maxRestarts) { state = "failed"; writeStatus(d); throw e }
            }
            queries += t.name -> startQuery(t)
            if (queriesStarted.isEmpty) queriesStarted = Some(Instant.now())
          }
        }
        state = "running"
        if (processingSince.isEmpty && activeTasks() >= expectedTasks) processingSince = Some(Instant.now())
    }
    writeStatus(d)
    if (!done) Thread.sleep(1000)
  }
} catch {
  case e: Throwable =>
    state = "failed"
    try writeStatus(desired()) catch { case _: Throwable => () }
    stopAll()
    throw e
}
dbutils.notebook.exit(s"""{"state":"$state"}""")
