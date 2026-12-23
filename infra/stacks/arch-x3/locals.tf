locals {
  architecture = "x3"

  tags = {
    project      = "sqllb-bench"
    architecture = local.architecture
    managed_by   = "terraform"
    owner        = var.owner
    Owner        = var.owner
  }

  # IAM tag keys are case-insensitive, so Owner and owner collide.
  tags_iam = {
    project      = "sqllb-bench"
    architecture = local.architecture
    managed_by   = "terraform"
    Owner        = var.owner
  }

  task_table_mappings = jsonencode({
    rules = [
      {
        "rule-type" = "selection"
        "rule-id"   = "100"
        "rule-name" = "include-probe"
        "object-locator" = {
          "schema-name" = "dbo"
          "table-name"  = "probe"
        }
        "rule-action" = "include"
      },
      {
        "rule-type" = "selection"
        "rule-id"   = "110"
        "rule-name" = "include-orders"
        "object-locator" = {
          "schema-name" = "dbo"
          "table-name"  = "orders"
        }
        "rule-action" = "include"
      },
      {
        "rule-type"   = "transformation"
        "rule-id"     = "200"
        "rule-name"   = "dbo-to-bench"
        "rule-target" = "schema"
        "object-locator" = {
          "schema-name" = "dbo"
        }
        "rule-action" = "rename"
        value         = "bench"
      }
    ]
  })

  task_settings_base = {
    TargetMetadata = {
      TargetSchema             = "bench"
      SupportLobs              = true
      FullLobMode              = false
      LobChunkSize             = 64
      LimitedSizeLobMode       = true
      LobMaxSize               = 32
      InlineLobMaxSize         = 0
      LoadMaxFileSize          = 0
      ParallelLoadThreads      = 0
      ParallelLoadBufferSize   = 0
      TaskRecoveryTableEnabled = false
    }
    FullLoadSettings = {
      TargetTablePrepMode             = "DO_NOTHING"
      CreatePkAfterFullLoad           = false
      StopTaskCachedChangesApplied    = false
      StopTaskCachedChangesNotApplied = false
      MaxFullLoadSubTasks             = 2
      TransactionConsistencyTimeout   = 600
      CommitRate                      = 10000
    }
    Logging = {
      EnableLogging = true
      LogComponents = [
        {
          Id       = "SOURCE_CAPTURE"
          Severity = "LOGGER_SEVERITY_DEFAULT"
        },
        {
          Id       = "TARGET_APPLY"
          Severity = "LOGGER_SEVERITY_DEFAULT"
        },
        {
          Id       = "TASK_MANAGER"
          Severity = "LOGGER_SEVERITY_DEFAULT"
        }
      ]
    }
    ControlTablesSettings = {
      ControlSchema                 = "bench"
      HistoryTimeslotInMinutes      = 5
      HistoryTableEnabled           = false
      SuspendedTablesTableEnabled   = false
      StatusTableEnabled            = false
      FullLoadExceptionTableEnabled = false
    }
    ErrorBehavior = {
      DataErrorPolicy                      = "LOG_ERROR"
      DataTruncationErrorPolicy            = "LOG_ERROR"
      DataErrorEscalationPolicy            = "SUSPEND_TABLE"
      DataErrorEscalationCount             = 0
      TableErrorPolicy                     = "SUSPEND_TABLE"
      TableErrorEscalationPolicy           = "STOP_TASK"
      TableErrorEscalationCount            = 0
      RecoverableErrorCount                = -1
      RecoverableErrorInterval             = 5
      RecoverableErrorThrottling           = true
      RecoverableErrorThrottlingMax        = 1800
      ApplyErrorDeletePolicy               = "IGNORE_RECORD"
      ApplyErrorInsertPolicy               = "LOG_ERROR"
      ApplyErrorUpdatePolicy               = "LOG_ERROR"
      ApplyErrorEscalationPolicy           = "LOG_ERROR"
      ApplyErrorEscalationCount            = 0
      FullLoadIgnoreConflicts              = true
      FailOnTransactionConsistencyBreached = false
      FailOnNoTablesCaptured               = true
    }
    ChangeProcessingDdlHandlingPolicy = {
      HandleSourceTableDropped   = true
      HandleSourceTableTruncated = true
      HandleSourceTableAltered   = true
    }
  }

  task_variants = {
    lowlat = {
      task_id             = "x3-lowlat"
      batch_apply_enabled = false
      change_processing_tuning = {
        BatchApplyPreserveTransaction = true
        MinTransactionSize            = 1
        CommitTimeout                 = 1
      }
    }
    batch = {
      task_id             = "x3-batch"
      batch_apply_enabled = true
      change_processing_tuning = {
        BatchApplyPreserveTransaction = true
        BatchApplyTimeoutMin          = 1
        BatchApplyTimeoutMax          = 5
        BatchSplitSize                = 1000
      }
    }
  }
}
