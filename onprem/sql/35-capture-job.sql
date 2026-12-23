-- Set the bench_cdc capture job's pollinginterval and make sure the job runs.
-- sqlcmd variable CDC_POLLING_INTERVAL: seconds, or -1 to keep the current
-- value (what `scripts/onprem.sh init` passes). The benchmark uses 5 (default
-- run) and 1 (tuned run); docs/02 §3. Every result records the value in effect.
--   scripts/onprem.sh pollinginterval 1
SET NOCOUNT ON;
USE bench_cdc;
GO
DECLARE @want INT = $(CDC_POLLING_INTERVAL);
DECLARE @cur INT = (SELECT pollinginterval FROM msdb.dbo.cdc_jobs
                    WHERE database_id = DB_ID() AND job_type = N'capture');
DECLARE @running BIT;

IF @want >= 0 AND (@cur IS NULL OR @cur <> @want)
BEGIN
    EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = @want;
    -- The new value takes effect when the job restarts.
    BEGIN TRY EXEC sys.sp_cdc_stop_job @job_type = N'capture'; END TRY BEGIN CATCH END CATCH;
    WAITFOR DELAY '00:00:03';
    PRINT CONCAT('pollinginterval changed ', @cur, ' -> ', @want, ' s');
END

SELECT @running = CASE WHEN EXISTS (
    SELECT 1 FROM msdb.dbo.sysjobs j
    JOIN msdb.dbo.sysjobactivity ja ON ja.job_id = j.job_id
    WHERE j.name = N'cdc.bench_cdc_capture'
      AND ja.session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)
      AND ja.start_execution_date IS NOT NULL AND ja.stop_execution_date IS NULL) THEN 1 ELSE 0 END;
IF @running = 0
BEGIN
    EXEC sys.sp_cdc_start_job @job_type = N'capture';
    PRINT 'capture job started';
END
GO
SELECT CONCAT('capture job pollinginterval=', pollinginterval, 's maxtrans=', maxtrans, ' maxscans=', maxscans,
              ' continuous=', continuous) AS capture_job
FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID(N'bench_cdc') AND job_type = N'capture';
GO
