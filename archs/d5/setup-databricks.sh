#!/usr/bin/env bash
# Idempotent Databricks-side setup for architecture D5.
#
#   archs/d5/setup-databricks.sh all        # every step below, in order
#   archs/d5/setup-databricks.sh sp         # shared SP sqllb-bench-sp (scripts/databricks/ensure-sp.sh)
#   archs/d5/setup-databricks.sh landing    # schema sqllb_d5, Zerobus landing tables, SP grants
#   archs/d5/setup-databricks.sh pipeline   # upload SDP source, create/update the continuous serverless pipeline
#   archs/d5/setup-databricks.sh lakebase   # project sqllb-d5 (2-16 CU, scale-to-zero, 300 s), read back + check
#   archs/d5/setup-databricks.sh catalog    # UC catalog sqllb_d5_lakebase on databricks_postgres
#   archs/d5/setup-databricks.sh synced     # Continuous synced tables bench.probe / bench.orders (one shared pipeline)
#   archs/d5/setup-databricks.sh role       # native PG login bench_probe (SELECT on bench), secret -> SM + .env
#   archs/d5/setup-databricks.sh verify     # print a JSON summary of everything above
#
# Secrets never reach argv or stdout. Writes <state>/outputs/arch-d5-databricks.json on verify.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../../scripts/lib/env.sh
. "$HERE/../../scripts/lib/env.sh"
# shellcheck source=lib.sh
. "$HERE/lib.sh"
D5_CMD="setup"

TMP="$(umask 077 && mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

step_sp() { "$HERE/../../scripts/databricks/ensure-sp.sh" >/dev/null; }

step_landing() {
  SP_CLIENT_ID="$(sp_client_id)"
  export UC_CATALOG UC_SCHEMA SP_CLIENT_ID
  dbsql_file "$HERE/databricks/00-landing.sql"
}

render_pipeline_spec() {
  PIPELINE_NAME="$PIPELINE_NAME" UC_CATALOG="$UC_CATALOG" UC_SCHEMA="$UC_SCHEMA" PIPELINE_WS_DIR="$PIPELINE_WS_DIR" \
    python3 -I -c '
import os, re, sys
t = open(sys.argv[1]).read()
print(re.sub(r"\$\{([A-Z_]+)\}", lambda m: os.environ[m.group(1)], t))' "$HERE/pipeline/pipeline.json.tmpl" >"$TMP/pipeline.json"
}

step_pipeline() {
  local id
  databricks workspace mkdirs "$PIPELINE_WS_DIR" "${DBX_ARGS[@]}"
  databricks workspace import "$PIPELINE_WS_DIR/d5_auto_cdc.sql" --file "$HERE/pipeline/d5_auto_cdc.sql" \
    --format RAW --overwrite "${DBX_ARGS[@]}"
  render_pipeline_spec
  id="$(pipeline_id "$PIPELINE_NAME")"
  if [ -z "$id" ]; then
    d5_log "creating pipeline $PIPELINE_NAME"
    id="$(databricks pipelines create --json "@$TMP/pipeline.json" "${DBX_ARGS[@]}" -o json | jq -r .pipeline_id)"
  else
    d5_log "updating pipeline $PIPELINE_NAME ($id)"
    jq --arg id "$id" '. + {id: $id}' "$TMP/pipeline.json" >"$TMP/pipeline-update.json"
    databricks pipelines update "$id" --json "@$TMP/pipeline-update.json" "${DBX_ARGS[@]}"
  fi
  d5_log "pipeline id $id"
}

step_lakebase() {
  if ! databricks postgres get-project "projects/$LB_PROJECT" "${DBX_ARGS[@]}" -o json >/dev/null 2>&1; then
    d5_log "creating Lakebase project $LB_PROJECT"
    cat >"$TMP/project.json" <<JSON
{
  "spec": {
    "display_name": "$LB_PROJECT",
    "pg_version": 17,
    "enable_pg_native_login": true,
    "default_endpoint_settings": {"autoscaling_limit_min_cu": 2, "autoscaling_limit_max_cu": 16, "suspend_timeout_duration": "300s"},
    "custom_tags": [{"key": "project", "value": "sqllb-bench"}, {"key": "architecture", "value": "d5"}]
  },
  "initial_endpoint_spec": {"autoscaling_limit_min_cu": 2, "autoscaling_limit_max_cu": 16, "suspend_timeout_duration": "300s"}
}
JSON
    databricks postgres create-project "$LB_PROJECT" --json "@$TMP/project.json" --timeout 30m "${DBX_ARGS[@]}" >/dev/null
  fi
  # The production branch defaults to a 24 h suspend: enforce 2-16 CU and 300 s explicitly on the endpoint.
  cat >"$TMP/endpoint.json" <<JSON
{"spec": {"endpoint_type": "ENDPOINT_TYPE_READ_WRITE", "autoscaling_limit_min_cu": 2, "autoscaling_limit_max_cu": 16, "suspend_timeout_duration": "300s"}}
JSON
  databricks postgres update-endpoint "$LB_ENDPOINT" \
    "spec.autoscaling_limit_min_cu,spec.autoscaling_limit_max_cu,spec.suspend_timeout_duration" \
    --json "@$TMP/endpoint.json" --timeout 15m "${DBX_ARGS[@]}" >/dev/null
  check_lakebase
}

# check_lakebase -> prints the read-back endpoint config; non-zero unless 2-16 CU, 300 s suspend, suspension on.
check_lakebase() {
  databricks postgres get-endpoint "$LB_ENDPOINT" "${DBX_ARGS[@]}" -o json >"$TMP/ep.json"
  databricks postgres get-project "projects/$LB_PROJECT" "${DBX_ARGS[@]}" -o json >"$TMP/proj.json"
  jq -c -s '.[0] as $e | .[1] as $p | {
      project: $p.name, pg_version: $p.status.pg_version, native_login: $p.status.enable_pg_native_login,
      custom_tags: $p.status.custom_tags, endpoint: $e.name, host: $e.status.hosts.host,
      state: $e.status.current_state,
      min_cu: ($e.status.autoscaling_limit_min_cu // $e.spec.autoscaling_limit_min_cu),
      max_cu: ($e.status.autoscaling_limit_max_cu // $e.spec.autoscaling_limit_max_cu),
      suspend_timeout: ($e.status.suspend_timeout_duration // $e.spec.suspend_timeout_duration),
      no_suspension: ($e.status.no_suspension // $e.spec.no_suspension // false)}' "$TMP/ep.json" "$TMP/proj.json" | tee "$TMP/lbcheck.json"
  jq -e '.min_cu == 2 and .max_cu == 16 and .suspend_timeout == "300s" and (.no_suspension | not)' "$TMP/lbcheck.json" >/dev/null ||
    { d5_log "Lakebase endpoint config does not match the contract (2-16 CU, 300 s suspend)"; return 1; }
}

step_catalog() {
  if databricks postgres get-catalog "catalogs/$LB_CATALOG" "${DBX_ARGS[@]}" -o json >/dev/null 2>&1 ||
    databricks catalogs get "$LB_CATALOG" "${DBX_ARGS[@]}" -o json >/dev/null 2>&1; then
    d5_log "catalog $LB_CATALOG exists"
    return 0
  fi
  d5_log "registering $LB_DATABASE of $LB_PROJECT as UC catalog $LB_CATALOG"
  databricks postgres create-catalog "$LB_CATALOG" --timeout 20m "${DBX_ARGS[@]}" \
    --json "{\"spec\": {\"postgres_database\": \"$LB_DATABASE\", \"branch\": \"$LB_BRANCH\"}}" >/dev/null
}

# create_synced NAME SOURCE PK [EXISTING_PIPELINE_ID]
create_synced() {
  local name="$1" src="$2" pk="$3" existing="${4:-}" pipe
  if databricks postgres get-synced-table "synced_tables/$name" "${DBX_ARGS[@]}" -o json >/dev/null 2>&1; then
    d5_log "synced table $name exists"
    return 0
  fi
  if [ -n "$existing" ]; then
    pipe="{\"existing_pipeline_id\": \"$existing\"}"
  else
    pipe="{\"new_pipeline_spec\": {\"storage_catalog\": \"$UC_CATALOG\", \"storage_schema\": \"$UC_SCHEMA\"}}"
  fi
  jq -n --arg src "$src" --arg pk "$pk" --arg br "$LB_BRANCH" --arg db "$LB_DATABASE" --argjson pipe "$pipe" \
    '{spec: ({source_table_full_name: $src, primary_key_columns: [$pk], scheduling_policy: "CONTINUOUS",
              branch: $br, postgres_database: $db, create_database_objects_if_missing: true} + $pipe)}' >"$TMP/synced.json"
  d5_log "creating Continuous synced table $name <- $src"
  databricks postgres create-synced-table "$name" --json "@$TMP/synced.json" --timeout 60m "${DBX_ARGS[@]}" >/dev/null
}

step_synced() {
  local pid
  create_synced "$SYNCED_PROBE" "$TARGET_PROBE" probe_id
  pid="$(synced_pipeline_id "$SYNCED_PROBE")"
  [ -n "$pid" ] || { d5_log "no pipeline id for $SYNCED_PROBE"; return 1; }
  create_synced "$SYNCED_ORDERS" "$TARGET_ORDERS" order_id "$pid"
  d5_log "synced-table pipeline $pid"
}

step_role() {
  local stored pw host
  host="$(lb_host)"
  stored="$(aws secretsmanager get-secret-value "${AWS_ARGS[@]}" --secret-id "$LB_SECRET" --query SecretString --output text 2>/dev/null || true)"
  if [ -n "$stored" ]; then
    pw="$(printf '%s' "$stored" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["probe_password"], end="")')"
  else
    pw="$(gen_password)"
  fi
  # Role + grants over an OAuth session. Synced tables are read-only in Postgres; bench_probe only reads.
  cat >"$TMP/role.sql" <<SQL
DO \$\$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$LB_PROBE_ROLE') THEN
    ALTER ROLE $LB_PROBE_ROLE WITH LOGIN PASSWORD '$pw';
  ELSE
    CREATE ROLE $LB_PROBE_ROLE WITH LOGIN PASSWORD '$pw';
  END IF;
END
\$\$;
GRANT CONNECT ON DATABASE $LB_DATABASE TO $LB_PROBE_ROLE;
GRANT USAGE ON SCHEMA $LB_SCHEMA TO $LB_PROBE_ROLE;
GRANT SELECT ON ALL TABLES IN SCHEMA $LB_SCHEMA TO $LB_PROBE_ROLE;
SQL
  lb_oauth_psql --quiet --file "$TMP/role.sql" >/dev/null
  jq -n --arg project "$LB_PROJECT" --arg endpoint_name "$LB_ENDPOINT" --arg host "$host" --arg database "$LB_DATABASE" \
    --arg schema "$LB_SCHEMA" --arg user "$LB_PROBE_ROLE" --arg pw "$pw" \
    '{project: $project, branch: "production", endpoint: "primary", endpoint_name: $endpoint_name, host: $host, port: 5432,
      database: $database, schema: $schema, probe_username: $user, probe_password: $pw,
      note: "D5 Postgres tables are owned by the synced-table pipeline (read-only); bench_probe has SELECT only"}' >"$TMP/lbsecret.json"
  if aws secretsmanager describe-secret "${AWS_ARGS[@]}" --secret-id "$LB_SECRET" >/dev/null 2>&1; then
    jq -n --arg id "$LB_SECRET" --rawfile s "$TMP/lbsecret.json" '{SecretId: $id, SecretString: $s}' |
      aws_json secretsmanager put-secret-value >/dev/null
  else
    jq -n --arg n "$LB_SECRET" --rawfile s "$TMP/lbsecret.json" '{Name: $n, Description: "Lakebase sqllb-d5 native login for the probe harness",
      SecretString: $s, Tags: [{Key: "project", Value: "sqllb-bench"}, {Key: "architecture", Value: "d5"},
      {Key: "owner", Value: "alex.feng@databricks.com"}, {Key: "Owner", Value: "alex.feng@databricks.com"}, {Key: "managed_by", Value: "script"}]}' |
      aws_json secretsmanager create-secret >/dev/null
  fi
  env_set LAKEBASE_D5_HOST "$host"
  env_set LAKEBASE_D5_PROBE_USER "$LB_PROBE_ROLE"
  env_set LAKEBASE_D5_PROBE_PASSWORD "$pw"
  # Prove the login works and can read both tables.
  PGPASSWORD="$pw" psql "host=$host user=$LB_PROBE_ROLE dbname=$LB_DATABASE sslmode=require" -At -v ON_ERROR_STOP=1 \
    -c "SELECT 'bench_probe ok', (SELECT count(*) FROM $LB_SCHEMA.probe), (SELECT count(*) FROM $LB_SCHEMA.orders)"
}

step_verify() {
  local pid spid out="$SQLLB_STATE_DIR/outputs/arch-d5-databricks.json"
  pid="$(pipeline_id "$PIPELINE_NAME")"
  spid="$(synced_pipeline_id "$SYNCED_PROBE")"
  check_lakebase >/dev/null || true
  jq -n --arg pid "$pid" --arg spid "$spid" --arg sp "$(sp_client_id)" --slurpfile lb "$TMP/lbcheck.json" \
    --arg sdp "$(databricks pipelines get "$pid" "${DBX_ARGS[@]}" -o json | jq -c '{state, health, continuous: .spec.continuous, serverless: .spec.serverless, tags: .spec.tags}')" \
    --arg sp_probe "$(databricks postgres get-synced-table "synced_tables/$SYNCED_PROBE" "${DBX_ARGS[@]}" -o json | jq -c '{state: .status.detailed_state, pipeline_id: .status.pipeline_id, last_sync_time: .status.last_sync_time}')" \
    --arg sp_orders "$(databricks postgres get-synced-table "synced_tables/$SYNCED_ORDERS" "${DBX_ARGS[@]}" -o json | jq -c '{state: .status.detailed_state, pipeline_id: .status.pipeline_id, last_sync_time: .status.last_sync_time}')" \
    '{arch: "d5", sp_client_id: $sp, zerobus_endpoint: "7474653045314606.zerobus.us-west-2.cloud.databricks.com",
      landing_tables: ["lakebase_sqlserver_catalog.sqllb_d5.landing_probe", "lakebase_sqlserver_catalog.sqllb_d5.landing_orders"],
      sdp_pipeline_id: $pid, sdp: ($sdp | fromjson),
      target_tables: ["lakebase_sqlserver_catalog.sqllb_d5.probe", "lakebase_sqlserver_catalog.sqllb_d5.orders"],
      lakebase: $lb[0], lakebase_catalog: "sqllb_d5_lakebase",
      synced_tables: {"sqllb_d5_lakebase.bench.probe": ($sp_probe | fromjson), "sqllb_d5_lakebase.bench.orders": ($sp_orders | fromjson)},
      synced_pipeline_id: $spid, postgres_tables: ["bench.probe", "bench.orders"]}' | tee "$out"
}

case "${1:-}" in
  sp) step_sp ;;
  landing) step_landing ;;
  pipeline) step_pipeline ;;
  lakebase) step_lakebase ;;
  catalog) step_catalog ;;
  synced) step_synced ;;
  role) step_role ;;
  verify) step_verify ;;
  all) step_sp; step_landing; step_pipeline; step_lakebase; step_catalog; step_synced; step_role; step_verify ;;
  *) sed -n '2,15p' "$0" >&2; exit 64 ;;
esac
