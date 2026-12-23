#!/usr/bin/env bash
# Create/configure sqllb-x2 and store native role credentials only in .env and Secrets Manager.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/../.." && pwd)"
# shellcheck source=../../scripts/lib/env.sh
. "$REPO_ROOT/scripts/lib/env.sh"

DBX_PROFILE="${DATABRICKS_PROFILE_BENCH:-sqlserver-lakebase}"
AWS_PROFILE="${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}"
AWS_REGION="${AWS_REGION_BENCH:-us-west-2}"
PROJECT="sqllb-x2"
ENDPOINT="projects/$PROJECT/branches/production/endpoints/primary"
SECRET_NAME="sqllb-bench/lakebase/x2"

tmpdir="$(umask 077 && mktemp -d)"
cleanup() {
  rm -rf "$tmpdir"
}
trap cleanup EXIT

json_file="$tmpdir/request.json"

project_exists() {
  databricks postgres get-project "projects/$PROJECT" --profile "$DBX_PROFILE" -o json >/dev/null 2>&1
}

if ! project_exists; then
  cat >"$json_file" <<JSON
{
  "spec": {
    "display_name": "$PROJECT",
    "pg_version": 17,
    "enable_pg_native_login": true,
    "default_endpoint_settings": {
      "autoscaling_limit_min_cu": 2,
      "autoscaling_limit_max_cu": 16,
      "suspend_timeout_duration": "300s"
    },
    "custom_tags": [
      {"key": "project", "value": "sqllb-bench"},
      {"key": "architecture", "value": "x2"}
    ]
  },
  "initial_endpoint_spec": {
    "autoscaling_limit_min_cu": 2,
    "autoscaling_limit_max_cu": 16,
    "suspend_timeout_duration": "300s"
  }
}
JSON
  databricks postgres create-project "$PROJECT" --json "@$json_file" --timeout 30m --profile "$DBX_PROFILE" >/dev/null
fi

cat >"$json_file" <<JSON
{
  "spec": {
    "endpoint_type": "ENDPOINT_TYPE_READ_WRITE",
    "autoscaling_limit_min_cu": 2,
    "autoscaling_limit_max_cu": 16,
    "suspend_timeout_duration": "300s"
  }
}
JSON
databricks postgres update-endpoint "$ENDPOINT" \
  "spec.autoscaling_limit_min_cu,spec.autoscaling_limit_max_cu,spec.suspend_timeout_duration" \
  --json "@$json_file" --timeout 15m --profile "$DBX_PROFILE" >/dev/null

cat >"$json_file" <<JSON
{"spec": {"enable_pg_native_login": true}}
JSON
databricks postgres update-project "projects/$PROJECT" "spec.enable_pg_native_login" \
  --json "@$json_file" --timeout 10m --profile "$DBX_PROFILE" >/dev/null || true

endpoint_json="$tmpdir/endpoint.json"
cred_json="$tmpdir/credential.json"
user_json="$tmpdir/user.json"
databricks postgres get-endpoint "$ENDPOINT" --profile "$DBX_PROFILE" -o json >"$endpoint_json"
databricks postgres generate-database-credential "$ENDPOINT" --profile "$DBX_PROFILE" -o json >"$cred_json"
databricks current-user me --profile "$DBX_PROFILE" -o json >"$user_json"

HOST="$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["status"]["hosts"]["host"])' "$endpoint_json")"
TOKEN="$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["token"])' "$cred_json")"
DBX_USER="$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["userName"])' "$user_json")"
secret_json="$tmpdir/secret.json"
if aws secretsmanager get-secret-value --profile "$AWS_PROFILE" --region "$AWS_REGION" --secret-id "$SECRET_NAME" --query SecretString --output text >"$secret_json" 2>/dev/null; then
  APPLY_PASSWORD="$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["password"])' "$secret_json")"
  PROBE_PASSWORD="$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["probe_password"])' "$secret_json")"
  SECRET_HOST="$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1])).get("host",""))' "$secret_json")"
  if [ "$SECRET_HOST" != "$HOST" ]; then
    echo "Lakebase secret host does not match endpoint host; refusing to rotate credentials" >&2
    exit 1
  fi
else
  APPLY_PASSWORD="$(gen_password)"
  PROBE_PASSWORD="$(gen_password)"
fi

sql_file="$tmpdir/setup.sql"
cat >"$sql_file" <<SQL
CREATE SCHEMA IF NOT EXISTS bench;
CREATE TABLE IF NOT EXISTS bench.probe (
  probe_id bigint PRIMARY KEY,
  run_id varchar(64) NOT NULL,
  op_seq integer NOT NULL,
  client_sent_utc timestamp(6) NOT NULL,
  db_commit_utc timestamp(6) NOT NULL,
  payload varchar(256)
);
CREATE TABLE IF NOT EXISTS bench.orders (
  order_id bigint PRIMARY KEY,
  customer_id integer NOT NULL,
  status varchar(16) NOT NULL,
  amount numeric(12,2) NOT NULL,
  note varchar(400),
  version integer NOT NULL,
  updated_utc timestamp(6) NOT NULL
);
DO \$\$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bench_apply') THEN
    ALTER ROLE bench_apply WITH LOGIN PASSWORD '$APPLY_PASSWORD';
  ELSE
    CREATE ROLE bench_apply WITH LOGIN PASSWORD '$APPLY_PASSWORD';
  END IF;
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bench_probe') THEN
    ALTER ROLE bench_probe WITH LOGIN PASSWORD '$PROBE_PASSWORD';
  ELSE
    CREATE ROLE bench_probe WITH LOGIN PASSWORD '$PROBE_PASSWORD';
  END IF;
END
\$\$;
GRANT USAGE, CREATE ON SCHEMA bench TO bench_apply;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON ALL TABLES IN SCHEMA bench TO bench_apply;
GRANT USAGE ON SCHEMA bench TO bench_probe;
GRANT SELECT ON ALL TABLES IN SCHEMA bench TO bench_probe;
ALTER DEFAULT PRIVILEGES IN SCHEMA bench GRANT SELECT ON TABLES TO bench_probe;
GRANT bench_apply TO CURRENT_USER;
ALTER TABLE bench.probe OWNER TO bench_apply;
ALTER TABLE bench.orders OWNER TO bench_apply;
SQL

PGPASSWORD="$TOKEN" psql "host=$HOST user=$DBX_USER dbname=databricks_postgres sslmode=require" \
  --set=ON_ERROR_STOP=1 --quiet --file "$sql_file" >/dev/null

jq -n \
  --arg project "$PROJECT" \
  --arg branch "production" \
  --arg endpoint "primary" \
  --arg endpoint_name "$ENDPOINT" \
  --arg host "$HOST" \
  --arg database "databricks_postgres" \
  --arg schema "bench" \
  --arg username "bench_apply" \
  --arg password "$APPLY_PASSWORD" \
  --arg probe_username "bench_probe" \
  --arg probe_password "$PROBE_PASSWORD" \
  '{
    project: $project, branch: $branch, endpoint: $endpoint, endpoint_name: $endpoint_name,
    host: $host, port: 5432, database: $database, schema: $schema,
    username: $username, password: $password,
    probe_username: $probe_username, probe_password: $probe_password
  }' >"$secret_json"

if aws secretsmanager describe-secret --profile "$AWS_PROFILE" --region "$AWS_REGION" --secret-id "$SECRET_NAME" >/dev/null 2>&1; then
  jq -n --arg id "$SECRET_NAME" --rawfile s "$secret_json" '{SecretId: $id, SecretString: $s}' \
    | AWS_PROFILE_BENCH="$AWS_PROFILE" AWS_REGION_BENCH="$AWS_REGION" aws_json secretsmanager put-secret-value >/dev/null
else
  jq -n --arg n "$SECRET_NAME" --rawfile s "$secret_json" '{
    Name: $n,
    Description: "Lakebase native roles for sqllb-bench X2",
    SecretString: $s,
    Tags: [
      {Key: "project", Value: "sqllb-bench"},
      {Key: "architecture", Value: "x2"},
      {Key: "owner", Value: "alex.feng@databricks.com"},
      {Key: "Owner", Value: "alex.feng@databricks.com"},
      {Key: "managed_by", Value: "script"}
    ]
  }' | AWS_PROFILE_BENCH="$AWS_PROFILE" AWS_REGION_BENCH="$AWS_REGION" aws_json secretsmanager create-secret >/dev/null
fi

env_set LAKEBASE_X2_HOST "$HOST"
env_set LAKEBASE_X2_APPLY_USER "bench_apply"
env_set LAKEBASE_X2_APPLY_PASSWORD "$APPLY_PASSWORD"
env_set LAKEBASE_X2_PROBE_USER "bench_probe"
env_set LAKEBASE_X2_PROBE_PASSWORD "$PROBE_PASSWORD"

check_json="$tmpdir/check.json"
owners_csv="$tmpdir/table-owners.csv"
databricks postgres get-endpoint "$ENDPOINT" --profile "$DBX_PROFILE" -o json >"$check_json"
if ! jq -e '
  def endpoint_min: (.status.autoscaling_limit_min_cu // .spec.autoscaling_limit_min_cu);
  def endpoint_max: (.status.autoscaling_limit_max_cu // .spec.autoscaling_limit_max_cu);
  def endpoint_suspend: (.status.suspend_timeout_duration // .spec.suspend_timeout_duration);
  (endpoint_min == 2 and endpoint_max == 16 and endpoint_suspend == "300s")
' "$check_json" >/dev/null; then
  echo "Lakebase endpoint read-back failed; expected min_cu=2 max_cu=16 suspend_timeout=300s" >&2
  jq -c '{
    min_cu: (.status.autoscaling_limit_min_cu // .spec.autoscaling_limit_min_cu),
    max_cu: (.status.autoscaling_limit_max_cu // .spec.autoscaling_limit_max_cu),
    suspend_timeout: (.status.suspend_timeout_duration // .spec.suspend_timeout_duration)
  }' "$check_json" >&2
  exit 1
fi

PGPASSWORD="$TOKEN" psql "host=$HOST user=$DBX_USER dbname=databricks_postgres sslmode=require" \
  --set=ON_ERROR_STOP=1 --csv --tuples-only \
  --command "SELECT tablename, tableowner FROM pg_tables WHERE schemaname = 'bench' ORDER BY tablename;" \
  >"$owners_csv"
if ! python3 -I - "$owners_csv" <<'PY'
import csv
import sys

rows = {row["tablename"]: row["tableowner"] for row in csv.DictReader(open(sys.argv[1]), fieldnames=["tablename", "tableowner"])}
expected = {"orders": "bench_apply", "probe": "bench_apply"}
if rows != expected:
    raise SystemExit(f"expected exactly {expected}, got {rows}")
PY
then
  echo "bench table ownership read-back failed; expected exactly orders/probe owned by bench_apply" >&2
  cat "$owners_csv" >&2
  exit 1
fi

jq -c --rawfile owners "$owners_csv" '{
  project: "sqllb-x2",
  endpoint: "primary",
  host_present: (.status.hosts.host != null),
  min_cu: (.status.autoscaling_limit_min_cu // .spec.autoscaling_limit_min_cu),
  max_cu: (.status.autoscaling_limit_max_cu // .spec.autoscaling_limit_max_cu),
  suspend_timeout: (.status.suspend_timeout_duration // .spec.suspend_timeout_duration),
  no_suspension: (.status.no_suspension // .spec.no_suspension),
  table_owners: (
    $owners
    | split("\n")
    | map(select(length > 0) | split(",") | {tablename: .[0], tableowner: .[1]})
  )
}' "$check_json"
