-- Arch D2: dedicated Lakeflow Connect ingestion login `lfc_ingest`, with exactly
-- the grants listed for "Non-Azure databases" on
--   https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/sql-server-privileges
-- (fetched 2026-12-23). The change-tracking grants on the tracked tables
-- (VIEW CHANGE TRACKING, VIEW DEFINITION, EXECUTE on the lakeflow functions) are
-- added by dbo.lakeflowSetupChangeTracking @User = 'lfc_ingest' (30-setup-ct.sql),
-- as the page's "Change tracking privilege requirements" section directs.
--
-- Not granted, on purpose:
--   VIEW SERVER STATE / VIEW SERVER PERFORMANCE STATE: the page recommends it only
--   for SCD type 2 on change tracking (commit times from sys.dm_tran_commit_table).
--   D2 uses SCD type 1.
--
-- Idempotent. The password comes from the sqlcmd scripting variable
-- $(LFC_INGEST_PASSWORD), which archs/d2/setup.sh fills from an environment
-- variable (never a literal in this file). Run as sa.
SET NOCOUNT ON;
SET XACT_ABORT ON;
USE master;
GO

IF SUSER_ID(N'lfc_ingest') IS NULL
    CREATE LOGIN lfc_ingest WITH PASSWORD = N'$(LFC_INGEST_PASSWORD)',
        DEFAULT_DATABASE = master, CHECK_POLICY = ON, CHECK_EXPIRATION = OFF;
ELSE
    ALTER LOGIN lfc_ingest WITH PASSWORD = N'$(LFC_INGEST_PASSWORD)', CHECK_POLICY = ON, CHECK_EXPIRATION = OFF;
ALTER LOGIN lfc_ingest ENABLE;
GO

-- master: VIEW ANY DATABASE
GRANT VIEW ANY DATABASE TO lfc_ingest;
GO

-- master: read access to system tables and views
IF DATABASE_PRINCIPAL_ID(N'lfc_ingest') IS NULL
    CREATE USER lfc_ingest FOR LOGIN lfc_ingest;
GO
GRANT SELECT ON OBJECT::sys.databases TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.schemas TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.tables TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.columns TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.key_constraints TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.foreign_keys TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.check_constraints TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.default_constraints TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.change_tracking_tables TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.change_tracking_databases TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.objects TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.views TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.triggers TO lfc_ingest;
GO

-- master: EXECUTE on the catalog stored procedures. The page's command column
-- says "in the database that you want to ingest", but SQL Server only allows
-- these grants in master (Msg 4629 elsewhere), which is also what the page's
-- "where to run" column and utility script v1.7's lakeflowFixPermissions use.
GRANT EXECUTE ON OBJECT::sys.sp_tables TO lfc_ingest;
GRANT EXECUTE ON OBJECT::sys.sp_columns_100 TO lfc_ingest;
GRANT EXECUTE ON OBJECT::sys.sp_pkeys TO lfc_ingest;
GRANT EXECUTE ON OBJECT::sys.sp_statistics_100 TO lfc_ingest;
GO

-- ======================================================== bench_ct (source) ===
USE bench_ct;
GO
IF DATABASE_PRINCIPAL_ID(N'lfc_ingest') IS NULL
    CREATE USER lfc_ingest FOR LOGIN lfc_ingest;
GO

-- VIEW DATABASE STATE
GRANT VIEW DATABASE STATE TO lfc_ingest;

-- SELECT on the schemas and tables to ingest
GRANT SELECT ON SCHEMA::dbo TO lfc_ingest;
GRANT SELECT ON OBJECT::dbo.orders TO lfc_ingest;
GRANT SELECT ON OBJECT::dbo.probe TO lfc_ingest;

-- SELECT on system views in the ingested database
GRANT SELECT ON OBJECT::sys.indexes TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.index_columns TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.columns TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.tables TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.fulltext_index_columns TO lfc_ingest;
GRANT SELECT ON OBJECT::sys.fulltext_indexes TO lfc_ingest;
GO
