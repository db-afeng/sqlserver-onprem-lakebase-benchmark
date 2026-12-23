#!/usr/bin/env bash
# Arch D2 build steps (idempotent; safe to re-run any step).
#
#   archs/d2/setup.sh sqlserver    lfc_ingest login + grants, utility objects v1.7, CT setup, verify
#   archs/d2/setup.sh secrets      Databricks secret scope sqllb-bench + Secrets Manager copy
#   archs/d2/setup.sh connection   UC connection (SQL CREATE CONNECTION, host = NCC domain)
#   archs/d2/setup.sh lakebase     project sqllb-d2 (2-16 CU, 300 s suspend), read back, UC catalog
#   archs/d2/setup.sh pipeline [default|speed]   LFC integrated CDC pipeline (continuous, serverless)
#   archs/d2/setup.sh synced       CDF check + Continuous synced tables bench.orders / bench.probe
#   archs/d2/setup.sh reader       native PG role sqllb_d2_reader (SELECT on bench.*), password to SM + .env
#   archs/d2/setup.sh outputs      refresh <state>/outputs/arch-d2-runtime.json
#   archs/d2/setup.sh install-state  copy control.sh/runbook.md/harness.yaml to <state>/archs/D2/
#   archs/d2/setup.sh all          everything above, in order
#
# Network (NCC, private endpoint, acceptance, workspace binding) and the UC
# schemas are Terraform: infra/stacks/arch-d2. Apply that first.
# The pipeline and synced steps need the AWS -> SQL Server path: they refuse to
# run until <state>/outputs/rtt-baseline.json has a non-null rtt_ms.
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

require_path_up() {
  local f="$SQLLB_STATE_DIR/outputs/rtt-baseline.json"
  if ! jq -e '.rtt_ms != null' "$f" >/dev/null 2>&1; then
    [ "${D2_SKIP_RTT_GATE:-0}" = 1 ] || die "AWS -> SQL Server path not up yet ($f has rtt_ms null); waiting is required (contract)"
  fi
}

# ------------------------------------------------------------- sqlserver ---
step_sqlserver() {
  mssql_load_secrets
  env_require MSSQL_SA_PASSWORD
  # Contract §9: no task may enable or disable CT/CDC on the shared SQL Server.
  # lakeflowSetupChangeTracking would enable CT if it were off, so require the
  # foundation's CT setup (database + both tables) to be in place already.
  local ct
  ct="$(d2_sql_sa "$SRC_DB" -h -1 -W -Q "SET NOCOUNT ON; SELECT CONCAT(
      (SELECT COUNT(*) FROM sys.change_tracking_databases WHERE database_id = DB_ID()), ':',
      (SELECT COUNT(*) FROM sys.change_tracking_tables WHERE object_id IN (OBJECT_ID('dbo.probe'), OBJECT_ID('dbo.orders'))))" \
    </dev/null | head -1 | tr -d '[:space:]')"
  [ "$ct" = "1:2" ] || die "Change Tracking is not on for $SRC_DB and both tables (got $ct); the foundation owns CT (onprem/sql/31-ct.sql), D2 must not enable it (contract §9)"
  env_load MSSQL_LFC_INGEST_PASSWORD
  if [ -z "${MSSQL_LFC_INGEST_PASSWORD:-}" ]; then
    env_set MSSQL_LFC_INGEST_PASSWORD "$(gen_password)"
    env_load MSSQL_LFC_INGEST_PASSWORD
    log "generated MSSQL_LFC_INGEST_PASSWORD (stored in .env, not printed)"
  fi
  export LFC_INGEST_PASSWORD="$MSSQL_LFC_INGEST_PASSWORD"

  log "creating/refreshing login $LFC_LOGIN and its grants"
  D2_SQLCMD_ENV=LFC_INGEST_PASSWORD d2_sql_sa master <"$D2_DIR/sql/10-lfc-ingest-login.sql"

  # The utility script has no redistribution licence, so it isn't committed:
  # fetch it into its own empty directory and pin the sha256 of v1.7.
  local dl sum
  dl="$(mktemp -d "${TMPDIR:-/tmp}/sqllb-d2-utility.XXXXXX")"
  curl -fsSL -o "$dl/utility_script.sql" "$LFC_UTILITY_URL"
  sum="$(shasum -a 256 "$dl/utility_script.sql" | awk '{print $1}')"
  if [ "$sum" != "$LFC_UTILITY_SHA256" ]; then
    if [ "${LFC_UTILITY_ALLOW_NEW:-0}" != 1 ]; then
      rm -rf "$dl"
      die "utility_script.sql sha256 $sum != pinned $LFC_UTILITY_SHA256 (v$LFC_UTILITY_VERSION). Review the new version, then rerun with LFC_UTILITY_ALLOW_NEW=1 and update lib.sh"
    fi
    log "WARNING: running a utility_script.sql that differs from the pinned v$LFC_UTILITY_VERSION ($sum)"
  fi
  log "installing Lakeflow utility objects (utility_script.sql v$LFC_UTILITY_VERSION) in $SRC_DB"
  # -x: no sqlcmd variable substitution inside Databricks' script.
  d2_sql_sa "$SRC_DB" -x <"$dl/utility_script.sql" >"$D2_STATE_DIR/utility-install.log"
  rm -rf "$dl"
  grep -E "Version|✓|✗|⚠|rror" "$D2_STATE_DIR/utility-install.log" | head -20 >&2 || true

  log "lakeflowSetupChangeTracking for dbo.orders, dbo.probe (user $LFC_LOGIN)"
  d2_sql_sa "$SRC_DB" <"$D2_DIR/sql/30-setup-ct.sql" | tee "$D2_STATE_DIR/setup-ct.log" >&2
  step_sqlserver_verify
}

step_sqlserver_verify() {
  mssql_load_secrets
  d2_sql_sa "$SRC_DB" -h -1 -W -s '|' <"$D2_DIR/sql/40-verify.sql" | tee "$D2_STATE_DIR/sqlserver-verify.txt"
}

# ---------------------------------------------------------------- secrets ---
step_secrets() {
  env_load MSSQL_LFC_INGEST_PASSWORD
  env_require MSSQL_LFC_INGEST_PASSWORD
  if ! dbx secrets list-scopes -o json | jq -e --arg s "$LFC_SECRET_SCOPE" 'any(.[]?; .name == $s)' >/dev/null; then
    dbx secrets create-scope "$LFC_SECRET_SCOPE"
    log "created secret scope $LFC_SECRET_SCOPE"
  fi
  printf '%s' "$MSSQL_LFC_INGEST_PASSWORD" | dbx secrets put-secret "$LFC_SECRET_SCOPE" "$LFC_SECRET_KEY"
  log "stored $LFC_SECRET_SCOPE/$LFC_SECRET_KEY"

  D2_SM_JSON="$(jq -n '{engine: "sqlserver", host: "172.28.0.10", port: 1433,
    uc_connection_host: env.SQLSERVER_DOMAIN, username: env.LFC_LOGIN,
    password: env.MSSQL_LFC_INGEST_PASSWORD, dbname: env.SRC_DB,
    jdbc_options: "encrypt=true;trustServerCertificate=true"}')"
  export D2_SM_JSON
  sm_put "$LFC_SM_SECRET" "SQL Server Lakeflow Connect ingestion login (arch D2)" D2_SM_JSON
  unset D2_SM_JSON
}

# ------------------------------------------------------------- connection ---
step_connection() {
  local stmt
  stmt="CREATE CONNECTION IF NOT EXISTS $UC_CONNECTION TYPE sqlserver OPTIONS (
    host '$SQLSERVER_DOMAIN',
    port '1433',
    user '$LFC_LOGIN',
    password secret('$LFC_SECRET_SCOPE', '$LFC_SECRET_KEY'),
    trustServerCertificate 'true'
  ) COMMENT 'sqllb-bench arch D2: on-prem SQL Server via NCC private endpoint (project=sqllb-bench, architecture=d2)'"
  dbx_sql "$stmt" >/dev/null
  dbx connections get "$UC_CONNECTION" -o json |
    jq -c '{name, connection_type, owner, host: .options.host, port: .options.port, user: .options.user, trustServerCertificate: .options.trustServerCertificate}' >&2
}

# --------------------------------------------------------------- lakebase ---
step_lakebase() {
  if ! dbx postgres get-project "projects/$LB_PROJECT" -o json >/dev/null 2>&1; then
    log "creating Lakebase project $LB_PROJECT"
    dbx postgres create-project "$LB_PROJECT" --json '{"spec": {
      "display_name": "sqllb-d2",
      "pg_version": 17,
      "enable_pg_native_login": true,
      "default_endpoint_settings": {"autoscaling_limit_min_cu": 2, "autoscaling_limit_max_cu": 16, "suspend_timeout_duration": "300s"},
      "custom_tags": [{"key": "project", "value": "sqllb-bench"}, {"key": "architecture", "value": "d2"}]}}' -o json >/dev/null
  fi
  local ep
  ep="$(lb_endpoint_name)"
  [ -n "$ep" ] || die "no read-write endpoint on $LB_BRANCH"
  # The production branch defaults to a 24 h suspend: set the contract values explicitly.
  dbx postgres update-endpoint "$ep" \
    "spec.autoscaling_limit_min_cu,spec.autoscaling_limit_max_cu,spec.suspend_timeout_duration" \
    --json '{"spec": {"autoscaling_limit_min_cu": 2, "autoscaling_limit_max_cu": 16, "suspend_timeout_duration": "300s"}}' \
    -o json >/dev/null
  step_lakebase_check
  if ! dbx postgres get-catalog "catalogs/$LB_CATALOG" -o json >/dev/null 2>&1; then
    log "registering Lakebase database $LB_DATABASE as UC catalog $LB_CATALOG"
    dbx postgres create-catalog "$LB_CATALOG" --json "{\"spec\": {\"postgres_database\": \"$LB_DATABASE\", \"branch\": \"$LB_BRANCH\"}}" -o json >/dev/null
  fi
  dbx postgres get-catalog "catalogs/$LB_CATALOG" -o json | jq -c '{name, spec, status}' >&2
}

# Read the endpoint back and fail unless it matches the contract (2-16 CU, 300 s, scale-to-zero on).
step_lakebase_check() {
  local ep
  ep="$(lb_endpoint_name)"
  dbx postgres get-endpoint "$ep" -o json | tee "$D2_STATE_DIR/lakebase-endpoint.json" | jq -e -c '
    (.status // .spec) as $s
    | {name, host: .status.hosts.host, state: .status.current_state,
       min_cu: $s.autoscaling_limit_min_cu, max_cu: $s.autoscaling_limit_max_cu,
       suspend: $s.suspend_timeout_duration, no_suspension: ($s.no_suspension // false)}
    | ., (if .min_cu == 2 and .max_cu == 16 and .suspend == "300s" and (.no_suspension | not)
          then empty else error("endpoint config does not match contract") end)' >&2
  dbx postgres get-project "projects/$LB_PROJECT" -o json | jq -c '{name, pg_version: (.status.pg_version // .spec.pg_version), custom_tags: (.status.custom_tags // .spec.custom_tags), native_login: (.status.enable_pg_native_login // .spec.enable_pg_native_login)}' >&2
}

# --------------------------------------------------------------- pipeline ---
step_pipeline() {
  require_path_up
  local mode="${1:-default}" pid
  pid="$(python3 -I "$D2_DIR/d2ctl.py" pipeline-apply --run-mode "$mode")"
  ids_set lfc_pipeline_id "$pid"
  log "LFC pipeline $pid ($mode)"
}

# ----------------------------------------------------------------- synced ---
step_synced() {
  require_path_up
  local t src pid="" props
  for t in probe orders; do
    src="$UC_CATALOG.$UC_SCHEMA.$t"
    props="$(dbx_sql "SHOW TBLPROPERTIES $src" | jq -c '[.rows[] | select(.[0] | test("enableChangeDataFeed|enableRowTracking|pipelines.type"))]')"
    log "$src properties: $props"
  done
  # One sync pipeline for both tables (docs: reuse pipelines across tables).
  # Setup only: get-synced-table connects to the Lakebase compute and wakes a
  # suspended endpoint; control.sh and the harness never call it.
  for t in probe orders; do
    local id="$LB_CATALOG.$LB_SCHEMA.$t" pk body
    if dbx postgres get-synced-table "synced_tables/$id" -o json >/dev/null 2>&1; then
      log "synced table $id exists"
    else
      case "$t" in probe) pk=probe_id ;; orders) pk=order_id ;; esac
      body="$(jq -n --arg src "$UC_CATALOG.$UC_SCHEMA.$t" --arg pk "$pk" --arg br "$LB_BRANCH" \
        --arg db "$LB_DATABASE" --arg sc "$UC_CATALOG" --arg ss "$SYNC_STORAGE_SCHEMA" --arg pid "$pid" \
        --argjson types "$(type_overrides "$t")" '
        {spec: ({source_table_full_name: $src, primary_key_columns: [$pk], scheduling_policy: "CONTINUOUS",
                branch: $br, postgres_database: $db, create_database_objects_if_missing: true,
                type_overrides: $types}
               + (if $pid == "" then {new_pipeline_spec: {storage_catalog: $sc, storage_schema: $ss}}
                  else {existing_pipeline_id: $pid} end))}')"
      log "creating synced table $id"
      dbx postgres create-synced-table "$id" --json "$body" --no-wait -o json | jq -c '{name}' >&2
      wait_synced_pipeline "$id"
    fi
    # Setup only (wakes Lakebase): records the sync pipeline id so control.sh never needs this call.
    [ -n "$pid" ] || pid="$(dbx postgres get-synced-table "synced_tables/$id" -o json | jq -r '.status.pipeline_id // empty')"
  done
  ids_set sync_pipeline_id "$pid"
  log "sync pipeline $pid"
}

# Postgres types matching docs/02 §3 (synced tables otherwise map STRING -> text,
# DECIMAL -> numeric without typmod, TIMESTAMP_NTZ -> timestamp).
type_overrides() {
  case "$1" in
    probe) jq -nc '[{column_name: "run_id", pg_type: "PG_SPECIFIC_TYPE_VARCHAR", size: 64},
                    {column_name: "payload", pg_type: "PG_SPECIFIC_TYPE_VARCHAR", size: 256}]' ;;
    orders) jq -nc '[{column_name: "status", pg_type: "PG_SPECIFIC_TYPE_VARCHAR", size: 16},
                     {column_name: "note", pg_type: "PG_SPECIFIC_TYPE_VARCHAR", size: 400}]' ;;
  esac
}

# Setup only (step_synced): polls get-synced-table, which wakes Lakebase.
wait_synced_pipeline() {
  local id="$1" i st
  for i in $(seq 1 90); do
    st="$(dbx postgres get-synced-table "synced_tables/$id" -o json 2>/dev/null |
      jq -c '{state: .status.detailed_state, phase: .status.provisioning_phase, pipeline: .status.pipeline_id, msg: .status.message}')"
    log "  $id: $st"
    case "$st" in *FAILED*) die "synced table $id failed: $st" ;; esac
    [ -n "$(jq -r '.pipeline // empty' <<<"$st")" ] && return 0
    [ "$i" -lt 90 ] && sleep 10
  done
  die "synced table $id did not get a pipeline in 15 min"
}

# ----------------------------------------------------------------- reader ---
# Native PG role for the probe harness (reads only). The apply engine (sync
# pipeline) runs as the creating Databricks identity and needs no password.
step_reader() {
  env_load "$LB_ENV_KEY"
  if [ -z "${!LB_ENV_KEY:-}" ]; then
    env_set "$LB_ENV_KEY" "$(gen_password)"
    env_load "$LB_ENV_KEY"
    log "generated $LB_ENV_KEY (stored in .env, not printed)"
  fi
  export LB_READER_PASSWORD="${!LB_ENV_KEY}"
  local ep host me
  ep="$(lb_endpoint_name)"
  host="$(dbx postgres get-endpoint "$ep" -o json | jq -r '.status.hosts.host')"
  me="$(dbx current-user me -o json | jq -r '.userName')"
  PGPASSWORD="$(dbx postgres generate-database-credential "$ep" -o json | jq -r '.token')" \
    psql "host=$host dbname=$LB_DATABASE user=$me sslmode=require" -v ON_ERROR_STOP=1 -q \
    -v role="$LB_READER_ROLE" -v schema="$LB_SCHEMA" -v owner="$me" <<'SQL'
\getenv pw LB_READER_PASSWORD
SELECT format('CREATE ROLE %I LOGIN', :'role') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'role') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'role', :'pw') \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), :'role') \gexec
SELECT format('GRANT USAGE ON SCHEMA %I TO %I', :'schema', :'role') \gexec
SELECT format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO %I', :'schema', :'role') \gexec
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON TABLES TO %I', :'owner', :'schema', :'role') \gexec
SQL
  D2_SM_JSON="$(HOST="$host" jq -n '{engine: "postgres", host: env.HOST, port: 5432, dbname: env.LB_DATABASE,
    username: env.LB_READER_ROLE, password: env.LB_READER_PASSWORD, sslmode: "require",
    tables: {probe: "bench.probe", orders: "bench.orders"}}')"
  export D2_SM_JSON
  sm_put "$LB_SM_SECRET" "Lakebase sqllb-d2 native reader role (probe harness)" D2_SM_JSON
  unset D2_SM_JSON LB_READER_PASSWORD
  log "role $LB_READER_ROLE ready on $host"
}

# ---------------------------------------------------------------- outputs ---
step_outputs() {
  local ep lfc sync
  ep="$(lb_endpoint_name)"
  lfc="$(lfc_pipeline_id)"
  sync="$(sync_pipeline_id)"
  jq -n --arg lfc "$lfc" --arg sync "$sync" --arg ep "$ep" \
    --arg host "$(dbx postgres get-endpoint "$ep" -o json | jq -r '.status.hosts.host')" \
    --arg conn "$UC_CONNECTION" --arg cat "$UC_CATALOG" --arg sch "$UC_SCHEMA" --arg lbcat "$LB_CATALOG" \
    '{lfc_pipeline_id: $lfc, sync_pipeline_id: $sync, uc_connection: $conn,
      delta_tables: {probe: "\($cat).\($sch).probe", orders: "\($cat).\($sch).orders"},
      synced_tables: {probe: "\($lbcat).bench.probe", orders: "\($lbcat).bench.orders"},
      lakebase: {project: env.LB_PROJECT, endpoint: $ep, host: $host, database: env.LB_DATABASE,
                 reader_role: env.LB_READER_ROLE, reader_secret: env.LB_SM_SECRET,
                 tables: {probe: "bench.probe", orders: "bench.orders"}}}' >"$SQLLB_STATE_DIR/outputs/arch-d2-runtime.json"
  jq -c . "$SQLLB_STATE_DIR/outputs/arch-d2-runtime.json"
}

# ---------------------------------------------------------- install-state ---
# Copy control.sh, runbook.md and harness.yaml to <state>/archs/D2/ (contract
# deliverable 4) and record where the repo is, so the copy can find lib.sh.
step_install_state() {
  local main
  cp "$D2_DIR/control.sh" "$D2_DIR/runbook.md" "$D2_DIR/harness.yaml" "$D2_STATE_DIR/"
  main="$(dirname "$(git -C "$D2_DIR" rev-parse --path-format=absolute --git-common-dir)")"
  printf '%s\n' "$(cd "$D2_DIR/../.." && pwd)" "$main" | awk '!seen[$0]++' >"$D2_STATE_DIR/repo"
  log "installed control.sh, runbook.md, harness.yaml in $D2_STATE_DIR (repo: $(paste -sd, "$D2_STATE_DIR/repo"))"
}

case "${1:-}" in
  sqlserver) step_sqlserver ;;
  sqlserver-verify) step_sqlserver_verify ;;
  secrets) step_secrets ;;
  connection) step_connection ;;
  lakebase) step_lakebase ;;
  lakebase-check) step_lakebase_check ;;
  pipeline) step_pipeline "${2:-default}" ;;
  synced) step_synced ;;
  reader) step_reader ;;
  outputs) step_outputs ;;
  install-state) step_install_state ;;
  all)
    step_sqlserver
    step_secrets
    step_connection
    step_lakebase
    step_pipeline "${2:-default}"
    step_synced
    step_reader
    step_outputs
    step_install_state
    ;;
  *) sed -n '2,18p' "$0" >&2; exit 2 ;;
esac
