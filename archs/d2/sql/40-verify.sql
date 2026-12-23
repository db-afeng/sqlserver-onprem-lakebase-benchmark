-- Arch D2: read-only verification of the LFC source setup on bench_ct.
-- Output: one "key|value..." line per fact (parsed by setup.sh into outputs).
SET NOCOUNT ON;
USE bench_ct;
GO
SELECT 'utility_version', dbo.lakeflowUtilityVersion();
SELECT 'platform', dbo.lakeflowDetectPlatform();
SELECT 'ct_db', retention_period, retention_period_units_desc, is_auto_cleanup_on
FROM sys.change_tracking_databases WHERE database_id = DB_ID();
SELECT 'ct_table', SCHEMA_NAME(t.schema_id) + '.' + t.name, ct.is_track_columns_updated_on
FROM sys.change_tracking_tables ct JOIN sys.tables t ON ct.object_id = t.object_id
ORDER BY 2;
SELECT 'lakeflow_object', name, type_desc FROM sys.objects WHERE name LIKE N'lakeflow%' ORDER BY name;
-- Effective permissions of lfc_ingest in bench_ct (database scope + tracked tables)
EXECUTE AS USER = N'lfc_ingest';
SELECT 'perm_db', permission_name FROM fn_my_permissions(NULL, 'DATABASE') ORDER BY 2;
SELECT 'perm_probe', permission_name FROM fn_my_permissions(N'dbo.probe', 'OBJECT') WHERE subentity_name = N'' ORDER BY 2;
SELECT 'perm_orders', permission_name FROM fn_my_permissions(N'dbo.orders', 'OBJECT') WHERE subentity_name = N'' ORDER BY 2;
SELECT 'ct_read_probe', COUNT(*) FROM CHANGETABLE(CHANGES dbo.probe, 0) AS c;
REVERT;
GO
EXECUTE AS LOGIN = N'lfc_ingest';
SELECT 'perm_server', permission_name FROM fn_my_permissions(NULL, 'SERVER') ORDER BY 2;
REVERT;
GO
