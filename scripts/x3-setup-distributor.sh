#!/usr/bin/env bash
set -euo pipefail

. scripts/lib/env.sh
. scripts/lib/mssql.sh

mssql_load_secrets

docker exec sqllb-sqlserver mkdir -p /var/opt/mssql/ReplData

dist_password="$(env_get MSSQL_DMS_X3_DISTRIBUTOR_PASSWORD || true)"
if [ -z "$dist_password" ]; then
  dist_password="$(gen_password)"
  env_set MSSQL_DMS_X3_DISTRIBUTOR_PASSWORD "$dist_password"
fi

SQLSERVER_DIST_PASSWORD="$dist_password" python3 - <<'PY' | sql_sa master
import os

password = os.environ["SQLSERVER_DIST_PASSWORD"].replace("'", "''")
print(f"""
DECLARE @server sysname = CONVERT(sysname, SERVERPROPERTY('ServerName'));

IF NOT EXISTS (SELECT 1 FROM sys.servers WHERE is_distributor = 1)
BEGIN
  EXEC sys.sp_adddistributor @distributor = @server, @password = N'{password}';
END;

IF DB_ID(N'distribution') IS NULL
BEGIN
  EXEC sys.sp_adddistributiondb @database = N'distribution';
END;

BEGIN TRY
  EXEC sys.sp_adddistpublisher
    @publisher = @server,
    @distribution_db = N'distribution',
    @security_mode = 1,
    @working_directory = N'/var/opt/mssql/ReplData';
END TRY
BEGIN CATCH
  IF ERROR_NUMBER() NOT IN (14099, 14114, 14115)
    THROW;
END CATCH;

IF NOT EXISTS (
  SELECT 1
  FROM sys.databases
  WHERE name = N'bench_cdc'
    AND is_published = 1
)
BEGIN
  EXEC sys.sp_replicationdboption @dbname = N'bench_cdc', @optname = N'publish', @value = N'true';
END;

SELECT CONCAT('publisher=', @server, '; distribution_db=', DB_NAME(DB_ID(N'distribution')));
""")
PY
