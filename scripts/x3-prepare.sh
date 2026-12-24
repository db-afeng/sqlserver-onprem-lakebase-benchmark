#!/usr/bin/env bash
set -euo pipefail

. scripts/lib/env.sh
. scripts/lib/mssql.sh

mssql_load_secrets

endpoint="projects/sqllb-x3/branches/production/endpoints/primary"
host="$(databricks postgres get-endpoint "$endpoint" --profile sqlserver-lakebase -o json |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["status"]["hosts"]["host"])')"

lakebase_password="$(gen_password)"
sqlserver_password="$(gen_password)"

env_set LAKEBASE_X3_HOST "$host"
env_set LAKEBASE_X3_DATABASE databricks_postgres
env_set LAKEBASE_X3_USER x3_dms
env_set LAKEBASE_X3_PASSWORD "$lakebase_password"
env_set MSSQL_DMS_X3_USER x3_dms
env_set MSSQL_DMS_X3_PASSWORD "$sqlserver_password"

token="$(databricks postgres generate-database-credential "$endpoint" --profile sqlserver-lakebase -o json |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["token"])')"

sql_file="$(mktemp)"
tmpdir=""
cleanup() {
  rm -f "${sql_file:-}"
  if [ -n "${tmpdir:-}" ]; then
    rm -rf "$tmpdir"
  fi
}
trap cleanup EXIT
chmod 600 "$sql_file"
LAKEBASE_PASSWORD="$lakebase_password" python3 - <<'PY' >"$sql_file"
import os

password = os.environ["LAKEBASE_PASSWORD"].replace("'", "''")
print(f"""
CREATE SCHEMA IF NOT EXISTS bench;

CREATE TABLE IF NOT EXISTS bench.probe (
  probe_id bigint PRIMARY KEY,
  run_id varchar(64) NOT NULL,
  op_seq integer NOT NULL,
  client_sent_utc timestamp(6) NOT NULL,
  db_commit_utc timestamp(6) NULL,
  payload varchar(256) NULL
);

CREATE TABLE IF NOT EXISTS bench.orders (
  order_id bigint PRIMARY KEY,
  customer_id integer NOT NULL,
  status varchar(16) NOT NULL,
  amount numeric(12,2) NOT NULL,
  note varchar(400) NULL,
  version integer NOT NULL,
  updated_utc timestamp(6) NOT NULL
);

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'x3_dms') THEN
    EXECUTE format('CREATE ROLE x3_dms LOGIN PASSWORD %L', '{password}');
  ELSE
    EXECUTE format('ALTER ROLE x3_dms WITH LOGIN PASSWORD %L', '{password}');
  END IF;
END $$;

GRANT USAGE, CREATE ON SCHEMA bench TO x3_dms;
GRANT SELECT, INSERT, UPDATE, DELETE ON bench.probe, bench.orders TO x3_dms;
GRANT x3_dms TO "alex.feng@databricks.com";
ALTER TABLE bench.probe OWNER TO x3_dms;
ALTER TABLE bench.orders OWNER TO x3_dms;
""")
PY

PGPASSWORD="$token" psql \
  "host=$host user=alex.feng@databricks.com dbname=databricks_postgres sslmode=require" \
  -v ON_ERROR_STOP=1 -f "$sql_file" >/dev/null

SQLSERVER_DMS_PASSWORD="$sqlserver_password" python3 - <<'PY' | sql_sa master >/dev/null
import os

password = os.environ["SQLSERVER_DMS_PASSWORD"].replace("'", "''")
print(f"""
IF NOT EXISTS (SELECT 1 FROM sys.sql_logins WHERE name = N'x3_dms')
BEGIN
  DECLARE @create nvarchar(max) = N'CREATE LOGIN [x3_dms] WITH PASSWORD = '
    + QUOTENAME(N'{password}', '''') + N', CHECK_POLICY = ON;';
  EXEC(@create);
END
ELSE
BEGIN
  DECLARE @alter nvarchar(max) = N'ALTER LOGIN [x3_dms] WITH PASSWORD = '
    + QUOTENAME(N'{password}', '''') + N';';
  EXEC(@alter);
END

IF IS_SRVROLEMEMBER(N'sysadmin', N'x3_dms') <> 1
  ALTER SERVER ROLE [sysadmin] ADD MEMBER [x3_dms];
""")
PY

tmpdir="$(mktemp -d)"
chmod 700 "$tmpdir"
lakebase_json="$tmpdir/lakebase.json"
sqlserver_json="$tmpdir/sqlserver.json"

LAKEBASE_PASSWORD="$lakebase_password" LAKEBASE_HOST="$host" python3 - <<'PY' >"$lakebase_json"
import json
import os

print(json.dumps({
    "username": "x3_dms",
    "password": os.environ["LAKEBASE_PASSWORD"],
    "engine": "postgres",
    "host": os.environ["LAKEBASE_HOST"],
    "serverName": os.environ["LAKEBASE_HOST"],
    "port": 5432,
    "dbname": "databricks_postgres",
    "databaseName": "databricks_postgres",
    "sslmode": "require",
}))
PY

SQLSERVER_DMS_PASSWORD="$sqlserver_password" python3 - <<'PY' >"$sqlserver_json"
import json
import os

print(json.dumps({
    "username": "x3_dms",
    "password": os.environ["SQLSERVER_DMS_PASSWORD"],
    "engine": "sqlserver",
    "host": "172.28.0.10",
    "serverName": "172.28.0.10",
    "port": 1433,
    "dbname": "bench_cdc",
    "databaseName": "bench_cdc",
}))
PY

upsert_secret() {
  local name="$1"
  local file="$2"

  if aws --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" \
    secretsmanager describe-secret --secret-id "$name" >/dev/null 2>&1; then
    aws --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" \
      secretsmanager put-secret-value --secret-id "$name" --secret-string "file://$file" >/dev/null
  else
    aws --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" \
      secretsmanager create-secret \
      --name "$name" \
      --secret-string "file://$file" \
      --tags \
      Key=project,Value=sqllb-bench \
      Key=architecture,Value=x3 \
      Key=managed_by,Value=script \
      Key=Owner,Value=alex.feng@databricks.com \
      Key=owner,Value=alex.feng@databricks.com >/dev/null
  fi
}

upsert_secret sqllb-bench/lakebase/x3 "$lakebase_json"
upsert_secret sqllb-bench/sqlserver/dms-x3 "$sqlserver_json"

printf 'prepared x3 Lakebase target and DMS source login for host %s\n' "$host"
