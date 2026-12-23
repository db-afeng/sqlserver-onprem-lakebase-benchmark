-- Change Tracking on both bench_ct tables (database-level CT is in
-- 10-databases.sql). Idempotent. The LFC utility script (lakeflowSetupChangeTracking,
-- DDL-support objects) is added later by the D2 task.
SET NOCOUNT ON;
USE bench_ct;
GO
IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_tables WHERE object_id = OBJECT_ID(N'dbo.probe'))
BEGIN
    ALTER TABLE dbo.probe ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = ON);
    PRINT 'CT enabled on dbo.probe';
END
GO
IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_tables WHERE object_id = OBJECT_ID(N'dbo.orders'))
BEGIN
    ALTER TABLE dbo.orders ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = ON);
    PRINT 'CT enabled on dbo.orders';
END
GO
PRINT 'ct ok';
GO
