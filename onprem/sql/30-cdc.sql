-- CDC on bench_cdc and both tables (docs/02 §3), plus the full backup that
-- AWS DMS requires before ongoing replication. Idempotent. Needs SQL Server
-- Agent running (MSSQL_AGENT_ENABLED=true) so the capture/cleanup jobs run.
SET NOCOUNT ON;
USE bench_cdc;
GO

IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = N'bench_cdc') = 0
BEGIN
    EXEC sys.sp_cdc_enable_db;
    PRINT 'CDC enabled on bench_cdc';
END
GO

-- Gating role for change data. Debezium needs membership (or db_owner);
-- members also need SELECT on the captured columns.
IF DATABASE_PRINCIPAL_ID(N'cdc_reader') IS NULL
    CREATE ROLE cdc_reader;
GO

IF (SELECT is_tracked_by_cdc FROM sys.tables WHERE object_id = OBJECT_ID(N'dbo.probe')) = 0
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'dbo', @source_name = N'probe', @capture_instance = N'dbo_probe',
        @role_name = N'cdc_reader', @supports_net_changes = 1;
    PRINT 'CDC enabled on dbo.probe';
END
GO
IF (SELECT is_tracked_by_cdc FROM sys.tables WHERE object_id = OBJECT_ID(N'dbo.orders')) = 0
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'dbo', @source_name = N'orders', @capture_instance = N'dbo_orders',
        @role_name = N'cdc_reader', @supports_net_changes = 1;
    PRINT 'CDC enabled on dbo.orders';
END
GO

-- The capture/cleanup jobs are created by the first sp_cdc_enable_table. Re-add
-- them if a previous run happened while Agent was down and they're missing.
IF NOT EXISTS (SELECT 1 FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID(N'bench_cdc') AND job_type = N'capture')
    EXEC sys.sp_cdc_add_job @job_type = N'capture';
IF NOT EXISTS (SELECT 1 FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID(N'bench_cdc') AND job_type = N'cleanup')
    EXEC sys.sp_cdc_add_job @job_type = N'cleanup';
GO

-- DMS prerequisite: FULL recovery (10-databases.sql) and a full backup taken
-- after the database was created. Backups live in the named volume.
IF NOT EXISTS (
    SELECT 1 FROM msdb.dbo.backupset b
    JOIN sys.databases d ON d.name = b.database_name
    WHERE b.database_name = N'bench_cdc' AND b.type = 'D' AND b.backup_finish_date > d.create_date)
BEGIN
    BACKUP DATABASE bench_cdc TO DISK = N'/var/opt/mssql/backup/bench_cdc_full.bak'
        WITH INIT, FORMAT, COMPRESSION, NAME = N'bench_cdc full (DMS prerequisite)';
    PRINT 'full backup of bench_cdc taken';
END
GO
PRINT 'cdc ok';
GO
