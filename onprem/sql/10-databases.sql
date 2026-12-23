-- Source databases (docs/02 §3). Idempotent.
--   bench_cdc: CDC source. FULL recovery + a full backup (AWS DMS prerequisite;
--              harmless for Debezium, which reads the CDC change tables).
--   bench_ct : Change Tracking source (retention 2 days, auto cleanup on).
--              SIMPLE recovery; snapshot isolation on (Microsoft's recommendation
--              for consistent CHANGETABLE reads).
SET NOCOUNT ON;
USE master;
GO

IF DB_ID(N'bench_cdc') IS NULL
BEGIN
    CREATE DATABASE bench_cdc;
    PRINT 'created bench_cdc';
END
GO
IF (SELECT recovery_model_desc FROM sys.databases WHERE name = N'bench_cdc') <> N'FULL'
    ALTER DATABASE bench_cdc SET RECOVERY FULL;
GO

IF DB_ID(N'bench_ct') IS NULL
BEGIN
    CREATE DATABASE bench_ct;
    PRINT 'created bench_ct';
END
GO
IF (SELECT recovery_model_desc FROM sys.databases WHERE name = N'bench_ct') <> N'SIMPLE'
    ALTER DATABASE bench_ct SET RECOVERY SIMPLE;
IF (SELECT snapshot_isolation_state FROM sys.databases WHERE name = N'bench_ct') = 0
    ALTER DATABASE bench_ct SET ALLOW_SNAPSHOT_ISOLATION ON;
GO
IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_databases WHERE database_id = DB_ID(N'bench_ct'))
    ALTER DATABASE bench_ct SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON);
ELSE
    ALTER DATABASE bench_ct SET CHANGE_TRACKING (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON);
GO
PRINT 'databases ok';
GO
