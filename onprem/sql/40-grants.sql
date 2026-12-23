-- Database users and grants for bench_reader (capture tools) and bench_writer
-- (probe harness + workload generator). Idempotent. Rationale per tool is in
-- onprem/README.md "Logins and grants".
SET NOCOUNT ON;
GO

-- ================================================================ bench_cdc ===
USE bench_cdc;
GO
IF DATABASE_PRINCIPAL_ID(N'bench_reader') IS NULL CREATE USER bench_reader FOR LOGIN bench_reader;
IF DATABASE_PRINCIPAL_ID(N'bench_writer') IS NULL CREATE USER bench_writer FOR LOGIN bench_writer;
GO
-- bench_reader, Debezium SQL Server connector (snapshot + streaming):
--   SELECT on captured tables, membership in the gating role, read access to
--   the cdc schema (change tables, lsn_time_mapping, change_tables).
GRANT SELECT ON SCHEMA::dbo TO bench_reader;
GRANT SELECT ON SCHEMA::cdc TO bench_reader;
ALTER ROLE cdc_reader ADD MEMBER bench_reader;
GRANT VIEW DATABASE STATE TO bench_reader;
GRANT VIEW DEFINITION TO bench_reader;
-- bench_reader, AWS DMS ongoing replication (self-managed, non-sysadmin):
--   DMS documents db_owner on the source database for every non-sysadmin
--   setup. This is the broadest grant here; drop it if X3 isn't used:
--   ALTER ROLE db_owner DROP MEMBER bench_reader;
ALTER ROLE db_owner ADD MEMBER bench_reader;
GO
-- bench_writer: DML on the benchmark tables; ALTER on orders for the
-- schema-change profile (ADD loyalty_tier).
GRANT SELECT, INSERT, UPDATE, DELETE ON OBJECT::dbo.probe TO bench_writer;
GRANT SELECT, INSERT, UPDATE, DELETE ON OBJECT::dbo.orders TO bench_writer;
GRANT ALTER ON OBJECT::dbo.orders TO bench_writer;
GO

-- ================================================================= bench_ct ===
USE bench_ct;
GO
IF DATABASE_PRINCIPAL_ID(N'bench_reader') IS NULL CREATE USER bench_reader FOR LOGIN bench_reader;
IF DATABASE_PRINCIPAL_ID(N'bench_writer') IS NULL CREATE USER bench_writer FOR LOGIN bench_writer;
GO
-- bench_reader, Lakeflow Connect (change tracking), database-level grants from
-- the LFC privileges page. VIEW CHANGE TRACKING is what CHANGETABLE() needs.
-- The LFC utility script (DDL-support objects, lakeflowSetupChangeTracking)
-- is applied by the D2 task.
GRANT VIEW DATABASE STATE TO bench_reader;
GRANT SELECT ON SCHEMA::dbo TO bench_reader;
GRANT VIEW CHANGE TRACKING ON SCHEMA::dbo TO bench_reader;
GRANT SELECT ON OBJECT::sys.indexes TO bench_reader;
GRANT SELECT ON OBJECT::sys.index_columns TO bench_reader;
GRANT SELECT ON OBJECT::sys.columns TO bench_reader;
GRANT SELECT ON OBJECT::sys.tables TO bench_reader;
GRANT SELECT ON OBJECT::sys.fulltext_index_columns TO bench_reader;
GRANT SELECT ON OBJECT::sys.fulltext_indexes TO bench_reader;
-- EXECUTE on sp_tables / sp_columns_100 / sp_pkeys / sp_statistics_100 can only
-- be granted in master (Msg 4629 elsewhere), so 00-server.sql grants them there.
GO
GRANT SELECT, INSERT, UPDATE, DELETE ON OBJECT::dbo.probe TO bench_writer;
GRANT SELECT, INSERT, UPDATE, DELETE ON OBJECT::dbo.orders TO bench_writer;
GRANT ALTER ON OBJECT::dbo.orders TO bench_writer;
GO
PRINT 'grants ok';
GO
