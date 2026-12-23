# shellcheck shell=bash
# shellcheck disable=SC2034  # settings consumed by the scripts that source this file
# Shared settings and helpers for architecture D5 scripts (setup, smoke, control).
# Source after scripts/lib/env.sh. Never prints secret values.

D5_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export D5_DIR

DBX_PROFILE="${DBX_PROFILE:-sqlserver-lakebase}"
WAREHOUSE_ID="${WAREHOUSE_ID:-6aeda13d215a8cce}"   # Serverless Starter Warehouse (shared, auto-stop 10 min)
WORKSPACE_ID="7474653045314606"
ZEROBUS_ENDPOINT="${WORKSPACE_ID}.zerobus.us-west-2.cloud.databricks.com"

UC_CATALOG="lakebase_sqlserver_catalog"
UC_SCHEMA="sqllb_d5"
LANDING_PROBE="$UC_CATALOG.$UC_SCHEMA.landing_probe"
LANDING_ORDERS="$UC_CATALOG.$UC_SCHEMA.landing_orders"
TARGET_PROBE="$UC_CATALOG.$UC_SCHEMA.probe"
TARGET_ORDERS="$UC_CATALOG.$UC_SCHEMA.orders"

PIPELINE_NAME="sqllb-bench-d5-auto-cdc"
PIPELINE_WS_DIR="/Workspace/Shared/sqllb-bench/d5/pipeline"

LB_PROJECT="sqllb-d5"
LB_BRANCH="projects/$LB_PROJECT/branches/production"
LB_ENDPOINT="$LB_BRANCH/endpoints/primary"
LB_DATABASE="databricks_postgres"
LB_CATALOG="sqllb_d5_lakebase"           # UC catalog registered on the Lakebase database
LB_SCHEMA="bench"                        # UC schema in LB_CATALOG == Postgres schema
SYNCED_PROBE="$LB_CATALOG.$LB_SCHEMA.probe"
SYNCED_ORDERS="$LB_CATALOG.$LB_SCHEMA.orders"
LB_SECRET="sqllb-bench/lakebase/d5"
LB_PROBE_ROLE="bench_probe"              # native PG login the probe harness reads with

SP_SECRET="sqllb-bench/databricks/sp"

ECS_CLUSTER="sqllb-bench-d5"
ECS_SERVICE="sqllb-bench-d5-debezium"

AWS_ARGS=(--profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH")
DBX_ARGS=(--profile "$DBX_PROFILE")

D5_VENV="${D5_VENV:-$SQLLB_STATE_DIR/venvs/d5}"

d5_log() { printf '%s d5 %s: %s\n' "$(date -u +%FT%TZ)" "${D5_CMD:-}" "$*" >&2; }

# dbsql SQL -> prints the Statement Execution API response JSON once the statement
# has finished; non-zero (and the error message on stderr) if it failed.
dbsql() {
  local body resp id state
  body="$(jq -nc --arg s "$1" --arg w "$WAREHOUSE_ID" \
    '{statement:$s, warehouse_id:$w, wait_timeout:"50s", on_wait_timeout:"CONTINUE", format:"JSON_ARRAY", disposition:"INLINE"}')"
  resp="$(databricks api post /api/2.0/sql/statements "${DBX_ARGS[@]}" --json "$body")"
  id="$(jq -r .statement_id <<<"$resp")"
  state="$(jq -r .status.state <<<"$resp")"
  while [ "$state" = PENDING ] || [ "$state" = RUNNING ]; do
    sleep 2
    resp="$(databricks api get "/api/2.0/sql/statements/$id" "${DBX_ARGS[@]}")"
    state="$(jq -r .status.state <<<"$resp")"
  done
  if [ "$state" != SUCCEEDED ]; then
    jq -r '.status.error.message // .status' <<<"$resp" >&2
    return 1
  fi
  printf '%s\n' "$resp"
}

# dbsql_rows SQL -> prints result rows as a JSON array of arrays
dbsql_rows() { dbsql "$1" | jq -c '.result.data_array // []'; }

# dbsql_file FILE -> runs each ';'-terminated statement (comments/blank lines skipped),
# after substituting ${VAR} placeholders from the environment (envsubst-style, listed vars only).
dbsql_file() {
  local f="$1" stmt
  while IFS= read -r -d $'\x1e' stmt; do
    [ -n "${stmt//[[:space:]]/}" ] || continue
    d5_log "sql: $(head -c 100 <<<"$stmt" | tr '\n' ' ')..."
    dbsql "$stmt" >/dev/null
  done < <(python3 -I - "$f" <<'PY'
import os, re, sys
text = open(sys.argv[1]).read()
text = "\n".join(l for l in text.splitlines() if not l.strip().startswith("--"))
text = re.sub(r"\$\{([A-Z_][A-Z0-9_]*)\}", lambda m: os.environ[m.group(1)], text)
for s in text.split(";"):
    if s.strip():
        sys.stdout.write(s.strip() + "\x1e")
PY
)
}

# sp_client_id -> application id of sqllb-bench-sp (from .env)
sp_client_id() { env_get DATABRICKS_SP_CLIENT_ID; }

# pipeline_id NAME -> id of the pipeline with that exact name, or empty
pipeline_id() {
  databricks pipelines list-pipelines "${DBX_ARGS[@]}" -o json --filter "name LIKE '$1'" |
    jq -r --arg n "$1" '[.[] | select(.name == $n)][0].pipeline_id // empty'
}

# synced_pipeline_id SYNCED_TABLE -> id of the managed pipeline behind a synced table, or empty.
# Setup/verify only: get-synced-table connects to the Lakebase compute and wakes a suspended endpoint
# (control.sh finds the pipeline by name instead).
synced_pipeline_id() {
  databricks postgres get-synced-table "synced_tables/$1" "${DBX_ARGS[@]}" -o json 2>/dev/null |
    jq -r '.status.pipeline_id // .status.data_synchronization_status.pipeline_id // empty'
}

# lb_host -> read-write endpoint host of the D5 Lakebase project
lb_host() {
  databricks postgres get-endpoint "$LB_ENDPOINT" "${DBX_ARGS[@]}" -o json | jq -r '.status.hosts.host'
}

# lb_oauth_psql ARGS... -> psql as the current Databricks user (OAuth token as password via env)
lb_oauth_psql() {
  local host user tok
  host="$(lb_host)"
  user="$(databricks current-user me "${DBX_ARGS[@]}" -o json | jq -r .userName)"
  tok="$(databricks postgres generate-database-credential "$LB_ENDPOINT" "${DBX_ARGS[@]}" -o json | jq -r .token)"
  PGPASSWORD="$tok" psql "host=$host user=$user dbname=$LB_DATABASE sslmode=require" -v ON_ERROR_STOP=1 "$@"
}
