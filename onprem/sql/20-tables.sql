-- Benchmark tables (docs/02 §3). Run once per source database with the sqlcmd
-- variable DB set (scripts/onprem.sh passes -v DB=bench_cdc / DB=bench_ct).
-- Idempotent: creates missing tables only, never drops data.
SET NOCOUNT ON;
USE [$(DB)];
GO

-- Latency probes, written only by the probe harness.
IF OBJECT_ID(N'dbo.probe', N'U') IS NULL
CREATE TABLE dbo.probe (
    probe_id        BIGINT        NOT NULL CONSTRAINT PK_probe PRIMARY KEY,
    run_id          VARCHAR(64)   NOT NULL,
    op_seq          INT           NOT NULL CONSTRAINT DF_probe_op_seq DEFAULT (0),
    client_sent_utc DATETIME2(7)  NOT NULL,
    db_commit_utc   DATETIME2(7)  NOT NULL CONSTRAINT DF_probe_db_commit_utc DEFAULT (SYSUTCDATETIME()),
    payload         VARCHAR(256)  NULL
);
GO

-- Workload table, written by the workload generator.
IF OBJECT_ID(N'dbo.orders', N'U') IS NULL
CREATE TABLE dbo.orders (
    order_id    BIGINT         NOT NULL CONSTRAINT PK_orders PRIMARY KEY,
    customer_id INT            NOT NULL,
    status      VARCHAR(16)    NOT NULL,
    amount      DECIMAL(12, 2) NOT NULL,
    note        NVARCHAR(400)  NULL,
    version     INT            NOT NULL CONSTRAINT DF_orders_version DEFAULT (1),
    updated_utc DATETIME2(7)   NOT NULL CONSTRAINT DF_orders_updated_utc DEFAULT (SYSUTCDATETIME())
);
GO
PRINT 'tables ok in $(DB)';
GO
