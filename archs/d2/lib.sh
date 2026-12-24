# shellcheck shell=bash
# Shared names and helpers for arch D2 (LFC integrated CDC -> synced table -> Lakebase).
# Source from archs/d2/*.sh. Secrets are read from the main checkout's .env via
# scripts/lib/env.sh and never printed or put on argv.
#
# Two layouts:
#   repo    archs/d2/lib.sh; the shared helpers are ../../scripts/lib/{env,mssql}.sh.
#   bundle  <state>/archs/D2/lib.sh, installed by archs/d2/install.sh; the helpers
#           are ./scripts/lib/{env,mssql}.sh next to a MAIN_CHECKOUT file naming
#           the main checkout. The bundle reads only itself, <state> and
#           <main checkout>/.env; its only git call is the bundled env.sh's
#           `git -C <main checkout>` (contract §10).

D2_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "$D2_DIR/scripts/lib/env.sh" ]; then
  D2_SHLIB="$D2_DIR/scripts/lib"
  # Without MAIN_CHECKOUT, env.sh would take <bundle>/../.. as the checkout.
  if [ ! -s "$D2_SHLIB/MAIN_CHECKOUT" ]; then
    echo "lib.sh: $D2_SHLIB/MAIN_CHECKOUT is missing or empty (re-install with archs/d2/install.sh)" >&2
    exit 1
  fi
else
  D2_SHLIB="$D2_DIR/../../scripts/lib"
fi
# shellcheck source=../../scripts/lib/env.sh
. "$D2_SHLIB/env.sh"
# shellcheck source=../../scripts/lib/mssql.sh
. "$D2_SHLIB/mssql.sh"

# A session-level DATABRICKS_WORKSPACE_ID overrides the profile's workspace_id
# (seen in agent sessions); always use the profile's own.
unset DATABRICKS_WORKSPACE_ID

export ARCH=d2 ARCH_UPPER=D2
export DBX_PROFILE="${DBX_PROFILE:-sqlserver-lakebase}"
export DBX_ACCOUNT_PROFILE="${DBX_ACCOUNT_PROFILE:-fe-aws-account}"
export DBX_WAREHOUSE_ID="${DBX_WAREHOUSE_ID:-6aeda13d215a8cce}" # Serverless Starter Warehouse

# Source (bench_ct, Change Tracking)
export SRC_DB=bench_ct
export LFC_LOGIN=lfc_ingest
export LFC_SECRET_SCOPE=sqllb-bench
export LFC_SECRET_KEY=d2-lfc-ingest-password
export LFC_SM_SECRET=sqllb-bench/sqlserver/lfc-ingest
# Utility objects script: not committed (no redistribution licence); fetched and pinned.
export LFC_UTILITY_URL=https://docs.databricks.com/aws/en/documents/utility_script.sql
export LFC_UTILITY_VERSION=1.7
export LFC_UTILITY_SHA256=8636499c79e0e1435aecd5e2f2ab4c5e4cb796d28a61b7ce8fc004ac0255a24c

# Databricks / UC
export UC_CATALOG=lakebase_sqlserver_catalog
export UC_SCHEMA=sqllb_d2
export UC_STAGING_SCHEMA=sqllb_d2_staging
export UC_CONNECTION=sqllb_bench_d2_sqlserver
export SQLSERVER_DOMAIN=sqlserver.onprem.sqllb-bench.internal
export LFC_PIPELINE_NAME=sqllb-bench-d2-lfc
export SYNC_STORAGE_SCHEMA="$UC_STAGING_SCHEMA"

# Lakebase
export LB_PROJECT=sqllb-d2
export LB_BRANCH="projects/$LB_PROJECT/branches/production"
export LB_DATABASE=databricks_postgres
export LB_CATALOG=sqllb_d2_lakebase      # UC catalog registered for the Lakebase database
export LB_SCHEMA=bench                    # synced tables land as Postgres bench.<table>
export LB_READER_ROLE=sqllb_d2_reader     # native PG role (harness reads)
export LB_SM_SECRET=sqllb-bench/lakebase/d2
export LB_ENV_KEY=LAKEBASE_D2_READER_PASSWORD

export D2_STATE_DIR="$SQLLB_STATE_DIR/archs/$ARCH_UPPER"
export D2_OUTPUTS="$SQLLB_STATE_DIR/outputs/arch-d2.json"
mkdir -p "$D2_STATE_DIR"

log() { printf '[d2] %s %s\n' "$(date -u +%H:%M:%SZ)" "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

dbx() { databricks --profile "$DBX_PROFILE" "$@"; }
dbx_account() { databricks --profile "$DBX_ACCOUNT_PROFILE" "$@"; }
awsb() { aws --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" "$@"; }

# sqlcmd as sa against DB, script on stdin. Extra env vars named in
# D2_SQLCMD_ENV (space-separated) are copied into the container by name
# (docker exec -e NAME), so sqlcmd sees them as $(NAME) scripting variables
# without their values touching argv.
d2_sql_sa() {
  local db="$1"
  shift
  local -a envs=(-e SQLCMDPASSWORD)
  local v
  for v in ${D2_SQLCMD_ENV:-}; do envs+=(-e "$v"); done
  SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" docker exec -i "${envs[@]}" "$MSSQL_CONTAINER" \
    "$SQLCMD" -C -S localhost -U sa -d "$db" -b -I "$@"
}

# Store a secret in Secrets Manager (create or update), value from env var named $3.
sm_put() {
  local name="$1" desc="$2" var="$3" arch="${4:-d2}"
  if awsb secretsmanager describe-secret --secret-id "$name" >/dev/null 2>&1; then
    SM_ID="$name" jq -n '{SecretId: env.SM_ID, SecretString: env.'"$var"'}' |
      aws_json secretsmanager put-secret-value >/dev/null
    log "updated Secrets Manager $name"
  else
    SM_ID="$name" SM_DESC="$desc" SM_ARCH="$arch" jq -n '{Name: env.SM_ID, Description: env.SM_DESC,
      SecretString: env.'"$var"',
      Tags: [{Key: "project", Value: "sqllb-bench"}, {Key: "owner", Value: "alex.feng@databricks.com"},
             {Key: "Owner", Value: "alex.feng@databricks.com"}, {Key: "architecture", Value: env.SM_ARCH},
             {Key: "managed_by", Value: "script"}]}' |
      aws_json secretsmanager create-secret >/dev/null
    log "created Secrets Manager $name"
  fi
}

# Run one SQL statement on the warehouse; prints the statement-execution JSON.
dbx_sql() {
  python3 -I "$D2_DIR/d2ctl.py" sql "$1"
}

# State helpers (IDs discovered at runtime, cached in $D2_STATE_DIR/ids.json).
ids_get() { jq -r --arg k "$1" '.[$k] // empty' "$D2_STATE_DIR/ids.json" 2>/dev/null || true; }
ids_set() {
  local f="$D2_STATE_DIR/ids.json" tmp
  [ -f "$f" ] || echo '{}' >"$f"
  tmp="$(mktemp)"
  jq --arg k "$1" --arg v "$2" '.[$k] = $v' "$f" >"$tmp" && mv "$tmp" "$f"
}

lfc_pipeline_id() {
  local id
  id="$(dbx pipelines list-pipelines --filter "name LIKE '$LFC_PIPELINE_NAME'" -o json 2>/dev/null |
    jq -r --arg n "$LFC_PIPELINE_NAME" '[.[]? | select(.name == $n)][0].pipeline_id // empty')" || true
  printf '%s' "$id"
}

# Sync pipeline id WITHOUT touching Lakebase, for control.sh and anything that
# may run while Lakebase is suspended. `databricks postgres get-synced-table`
# connects to the Lakebase compute and wakes a suspended endpoint (seen in D2
# and D5, IDLE -> ACTIVE in 3-10 s), so lib.sh has no helper that calls it.
# Its only callers are setup.sh synced, teardown.sh, `control.sh status --tables`
# and restart-proof.sh, each commented at the call site.
# Order: ids.json cache -> <state>/outputs/arch-d2-runtime.json -> the pipeline
# list (the service names it "Synced table: <catalog>.<schema>.<first table> <suffix>").
# Prints nothing if unknown.
sync_pipeline_id() {
  local id
  id="$(ids_get sync_pipeline_id)"
  [ -n "$id" ] || id="$(jq -r '.sync_pipeline_id // empty' "$SQLLB_STATE_DIR/outputs/arch-d2-runtime.json" 2>/dev/null || true)"
  if [ -z "$id" ]; then
    id="$(dbx pipelines list-pipelines --filter "name LIKE 'Synced table: $LB_CATALOG.$LB_SCHEMA.%'" -o json 2>/dev/null |
      jq -r '[.[]? | .pipeline_id] | if length == 1 then .[0] else empty end')" || true
  fi
  printf '%s' "$id"
}

# Read-write endpoint name (control-plane list; doesn't wake Lakebase). Lakebase
# state comes from `postgres get-endpoint` (.status.current_state ACTIVE|IDLE),
# which also doesn't wake it.
lb_endpoint_name() {
  dbx postgres list-endpoints "$LB_BRANCH" -o json 2>/dev/null |
    jq -r '[.[]? | select(.status.endpoint_type == "ENDPOINT_TYPE_READ_WRITE" or .spec.endpoint_type == "ENDPOINT_TYPE_READ_WRITE")][0].name // empty' || true
}
