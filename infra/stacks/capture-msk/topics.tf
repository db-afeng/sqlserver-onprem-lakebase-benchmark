# Topics are created explicitly (MSK topic API) so partition counts are fixed
# before any producer or consumer can auto-create them with broker defaults.
# Partitions stay small: Spark RTM (D3) needs task slots >= partitions.
#
#   <prefix>.bench_cdc.dbo.probe    1 partition   latency probes (per-key order is all that matters)
#   <prefix>.bench_cdc.dbo.orders   3 partitions  workload table (lets sinks apply 3 ways in parallel)
#
# Data topics keep everything (retention -1): the topic is the shared changelog
# for three apply engines (X1, D3, D4), and an engine added later can rebuild
# from offset 0. Benchmark volume is a few GB per full suite.

locals {
  data_topics = {
    probe  = { name = "${var.topic_prefix}.bench_cdc.dbo.probe", partitions = var.probe_partitions }
    orders = { name = "${var.topic_prefix}.bench_cdc.dbo.orders", partitions = var.orders_partitions }
  }
  schema_history_topic = "${var.topic_prefix}.schema-history.bench_cdc"
  heartbeat_topic      = "__debezium-heartbeat.${var.topic_prefix}"
  # Internal topics of the capture Kafka Connect cluster (ECS service, group.id
  # sqllb-capture-connect). Source offsets live in __sqllb_capture_connect_offsets,
  # keyed by the connector name, so a stopped (scaled to 0) or even re-registered
  # connector resumes from the stored LSN instead of re-snapshotting.
  source_offsets_topic = "__sqllb_capture_connect_offsets"
  connect_internal_topics = {
    configs = { name = "__sqllb_capture_connect_configs", partitions = 1 } # must be 1
    status  = { name = "__sqllb_capture_connect_status", partitions = 5 }
  }
}

resource "aws_msk_topic" "data" {
  for_each           = local.data_topics
  cluster_arn        = aws_msk_cluster.main.arn
  name               = each.value.name
  partition_count    = each.value.partitions
  replication_factor = 3
  configs = jsonencode({
    "cleanup.policy"      = "delete"
    "retention.ms"        = "-1"
    "retention.bytes"     = "-1"
    "min.insync.replicas" = "2"
  })
}

# Debezium requires a single partition and unlimited retention.
resource "aws_msk_topic" "schema_history" {
  cluster_arn        = aws_msk_cluster.main.arn
  name               = local.schema_history_topic
  partition_count    = 1
  replication_factor = 3
  configs = jsonencode({
    "cleanup.policy"      = "delete"
    "retention.ms"        = "-1"
    "retention.bytes"     = "-1"
    "min.insync.replicas" = "2"
  })
}

resource "aws_msk_topic" "heartbeat" {
  cluster_arn        = aws_msk_cluster.main.arn
  name               = local.heartbeat_topic
  partition_count    = 1
  replication_factor = 3
  configs = jsonencode({
    "cleanup.policy" = "delete"
    "retention.ms"   = "86400000"
  })
}

resource "aws_msk_topic" "source_offsets" {
  cluster_arn        = aws_msk_cluster.main.arn
  name               = local.source_offsets_topic
  partition_count    = 5
  replication_factor = 3
  configs = jsonencode({
    "cleanup.policy"      = "compact"
    "min.insync.replicas" = "2"
  })
}

resource "aws_msk_topic" "connect_internal" {
  for_each           = local.connect_internal_topics
  cluster_arn        = aws_msk_cluster.main.arn
  name               = each.value.name
  partition_count    = each.value.partitions
  replication_factor = 3
  configs = jsonencode({
    "cleanup.policy"      = "compact"
    "min.insync.replicas" = "2"
  })
}
