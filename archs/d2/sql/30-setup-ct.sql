-- Arch D2: register dbo.orders and dbo.probe with the Lakeflow utility objects
-- (installed from utility_script.sql v1.7 by archs/d2/setup.sh) and grant the
-- change-tracking privileges to lfc_ingest. Run as sa (db_owner) in bench_ct.
--
-- Change Tracking is already on for bench_ct (retention 2 DAYS, auto cleanup
-- ON, set by the foundation's onprem/sql/31-ct.sql) and on both tables.
-- lakeflowSetupChangeTracking only runs ALTER DATABASE ... SET CHANGE_TRACKING
-- when CT is OFF at database level, so it leaves retention alone; @Retention is
-- therefore not passed. Tables that already have CT are skipped, apart from the
-- grants. @CreateDdlSupportingObjects stays at its default 0 (no DDL audit
-- table or trigger): new nullable columns without DEFAULT, like the
-- schema-change profile's loyalty_tier, are picked up by the connector itself.
SET NOCOUNT ON;
USE bench_ct;
GO
EXEC dbo.lakeflowSetupChangeTracking
    @Tables = N'dbo.orders,dbo.probe',
    @User = N'lfc_ingest';
GO
