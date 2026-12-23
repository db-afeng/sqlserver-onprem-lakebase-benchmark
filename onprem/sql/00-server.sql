-- Server-level objects: bench logins and the server/master/msdb grants the
-- capture tools document. Idempotent. Passwords come from sqlcmd scripting
-- variables that scripts/onprem.sh fills from environment variables (never
-- literals in this file):
--   $(BENCH_READER_PASSWORD)  $(BENCH_WRITER_PASSWORD)
-- Grant rationale per tool: onprem/README.md "Logins and grants".
SET NOCOUNT ON;
SET XACT_ABORT ON;
USE master;
GO

-- ----------------------------------------------------------------- logins ---
IF SUSER_ID(N'bench_reader') IS NULL
    CREATE LOGIN bench_reader WITH PASSWORD = N'$(BENCH_READER_PASSWORD)',
        DEFAULT_DATABASE = master, CHECK_POLICY = ON, CHECK_EXPIRATION = OFF;
ELSE
    ALTER LOGIN bench_reader WITH PASSWORD = N'$(BENCH_READER_PASSWORD)', CHECK_POLICY = ON, CHECK_EXPIRATION = OFF;
ALTER LOGIN bench_reader ENABLE;

IF SUSER_ID(N'bench_writer') IS NULL
    CREATE LOGIN bench_writer WITH PASSWORD = N'$(BENCH_WRITER_PASSWORD)',
        DEFAULT_DATABASE = master, CHECK_POLICY = ON, CHECK_EXPIRATION = OFF;
ELSE
    ALTER LOGIN bench_writer WITH PASSWORD = N'$(BENCH_WRITER_PASSWORD)', CHECK_POLICY = ON, CHECK_EXPIRATION = OFF;
ALTER LOGIN bench_writer ENABLE;
GO

-- -------------------------------------------- server-level (bench_reader) ---
-- VIEW SERVER STATE: Debezium's default Agent-status check; DMS ongoing
--   replication; LFC change tracking (commit times from sys.dm_tran_commit_table).
-- VIEW ANY DEFINITION: DMS ongoing replication (non-sysadmin).
-- VIEW ANY DATABASE: LFC (also granted to public by default).
GRANT VIEW SERVER STATE TO bench_reader;
GRANT VIEW ANY DEFINITION TO bench_reader;
GRANT VIEW ANY DATABASE TO bench_reader;
GO

-- ------------------------------------------------- master (bench_reader) ---
IF DATABASE_PRINCIPAL_ID(N'bench_reader') IS NULL
    CREATE USER bench_reader FOR LOGIN bench_reader;
GO
-- LFC metadata discovery (docs: sql-server-privileges, non-Azure master grants).
GRANT SELECT ON OBJECT::sys.databases TO bench_reader;
GRANT SELECT ON OBJECT::sys.schemas TO bench_reader;
GRANT SELECT ON OBJECT::sys.tables TO bench_reader;
GRANT SELECT ON OBJECT::sys.columns TO bench_reader;
GRANT SELECT ON OBJECT::sys.key_constraints TO bench_reader;
GRANT SELECT ON OBJECT::sys.foreign_keys TO bench_reader;
GRANT SELECT ON OBJECT::sys.check_constraints TO bench_reader;
GRANT SELECT ON OBJECT::sys.default_constraints TO bench_reader;
GRANT SELECT ON OBJECT::sys.change_tracking_tables TO bench_reader;
GRANT SELECT ON OBJECT::sys.change_tracking_databases TO bench_reader;
GRANT SELECT ON OBJECT::sys.objects TO bench_reader;
GRANT SELECT ON OBJECT::sys.views TO bench_reader;
GRANT SELECT ON OBJECT::sys.triggers TO bench_reader;
GRANT EXECUTE ON OBJECT::sys.sp_tables TO bench_reader;
GRANT EXECUTE ON OBJECT::sys.sp_columns_100 TO bench_reader;
GRANT EXECUTE ON OBJECT::sys.sp_pkeys TO bench_reader;
GRANT EXECUTE ON OBJECT::sys.sp_statistics_100 TO bench_reader;
GO
-- DMS ongoing replication without sysadmin (standalone server, master grants).
-- The awsdms.* wrapper objects (certificate-signed procedures), the distributor
-- and EnableNonSysadminWrapper are X3-specific and are NOT created here; see
-- onprem/README.md.
GRANT SELECT ON OBJECT::sys.fn_dblog TO bench_reader;
GRANT EXECUTE ON OBJECT::sys.sp_repldone TO bench_reader;
GRANT EXECUTE ON OBJECT::sys.sp_replincrementlsn TO bench_reader;
GRANT EXECUTE ON OBJECT::sys.sp_addpublication TO bench_reader;
GRANT EXECUTE ON OBJECT::sys.sp_addarticle TO bench_reader;
GRANT EXECUTE ON OBJECT::sys.sp_articlefilter TO bench_reader;
GO

-- --------------------------------------------------- msdb (bench_reader) ---
USE msdb;
GO
IF DATABASE_PRINCIPAL_ID(N'bench_reader') IS NULL
    CREATE USER bench_reader FOR LOGIN bench_reader;
GO
-- DMS reads backup history to find log backups.
GRANT SELECT ON OBJECT::dbo.backupset TO bench_reader;
GRANT SELECT ON OBJECT::dbo.backupmediafamily TO bench_reader;
GRANT SELECT ON OBJECT::dbo.backupfile TO bench_reader;
GO
PRINT 'server: logins and server-level grants ok';
GO
