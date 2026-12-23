#!/usr/bin/env bash
# Lakebase target for D3 (docs/02 §2, §3, §8, §9): project sqllb-d3, 2-16 CU,
# scale-to-zero on, 300 s suspend; schema bench with bench.probe / bench.orders.
#
# Roles:
#   bench_apply   native PG role used by the RTM foreach writer (Scala ForeachWriter on the
#                 executors, which can't refresh OAuth tokens). Owns schema bench and both
#                 tables (contract §9: the apply engine's role owns the target tables).
#   bench_probe   native PG role, read-only, for the probe harness / smoke polling.
#   <SP app id>   OAuth role for sqllb-bench-sp (the job's run-as identity), used only by the
#                 native format("postgresql") sink mode (upsert-only, D3_SINK_MODE=native);
#                 gets SELECT/INSERT/UPDATE on the tables.
#
#   archs/d3/lakebase.sh setup     create/repair everything (idempotent; keeps existing passwords)
#   archs/d3/lakebase.sh check     read the endpoint config back; exit 1 unless 2-16 CU / 300 s / suspension on
#   archs/d3/lakebase.sh sql       run SQL from stdin as the caller (OAuth), e.g. for smoke checks
#   archs/d3/lakebase.sh destroy --yes   delete the project (--purge), the AWS secret and the Databricks secret
#
# Secrets: AWS Secrets Manager sqllb-bench/lakebase/d3 {host, port, database, schema, username,
# password, probe_username, probe_password, ...}; .env LAKEBASE_D3_*; Databricks secret scope
# sqllb-bench key lakebase-d3 (bench_apply's password, read by the job; sqllb-bench-sp has READ).
# Passwords travel only through stdin/env and 0600 temp files. Nothing secret is printed or put on argv.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../../scripts/lib/env.sh
. "$HERE/../../scripts/lib/env.sh"

ARCH=d3
PROJECT="sqllb-$ARCH"
BRANCH=production
ENDPOINT_ID=primary
EP="projects/$PROJECT/branches/$BRANCH/endpoints/$ENDPOINT_ID"
DB=databricks_postgres
SCHEMA=bench
APPLY_ROLE=bench_apply
PROBE_ROLE=bench_probe
SP_APP_ID="${D3_SP_APP_ID:-14024e41-afd9-49b2-a328-0b2ef5b4c88a}" # sqllb-bench-sp
SP_ROLE_ID=sqllb-bench-sp
SECRET="sqllb-bench/lakebase/$ARCH"
DBX_SCOPE=sqllb-bench
DBX_KEY="lakebase-$ARCH"
OWNER_TAG="alex.feng@databricks.com"
DBX=(--profile "${DBX_PROFILE:-sqlserver-lakebase}")
AWSA=(--profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH")
OUT="$SQLLB_STATE_DIR/outputs/lakebase-$ARCH.json"
log() { printf '[lakebase-%s] %s\n' "$ARCH" "$*" >&2; }

ep_json() { databricks postgres get-endpoint "$EP" "${DBX[@]}" -o json; }
ep_host() { ep_json | jq -er '.status.hosts.host'; }

# psql_owner [psql args...] < sql : connect as the caller with a fresh OAuth token.
psql_owner() {
  local host user token
  host="$(ep_host)"
  user="$(databricks current-user me "${DBX[@]}" -o json | jq -r .userName)"
  token="$(databricks postgres generate-database-credential "$EP" "${DBX[@]}" -o json | jq -r .token)"
  PGPASSWORD="$token" PGSSLMODE=require PGCONNECT_TIMEOUT=60 PGAPPNAME=sqllb-bench-d3-setup \
    psql -X -q -v ON_ERROR_STOP=1 -v VERBOSITY=terse -h "$host" -U "$user" -d "$DB" "$@"
}

ensure_project() {
  if databricks postgres get-project "projects/$PROJECT" "${DBX[@]}" -o json >/dev/null 2>&1; then
    log "project $PROJECT exists"
  else
    log "creating project $PROJECT (waits for the operation)"
    databricks postgres create-project "$PROJECT" "${DBX[@]}" -o json --timeout 30m --json "$(jq -nc --arg p "$PROJECT" --arg a "$ARCH" '{
      spec: {
        display_name: $p, pg_version: 17, enable_pg_native_login: true,
        default_endpoint_settings: {autoscaling_limit_min_cu: 2, autoscaling_limit_max_cu: 16, suspend_timeout_duration: "300s"},
        custom_tags: [{key: "project", value: "sqllb-bench"}, {key: "architecture", value: $a}]
      },
      initial_endpoint_spec: {autoscaling_limit_min_cu: 2, autoscaling_limit_max_cu: 16, suspend_timeout_duration: "300s"}
    }')" >/dev/null
  fi
  if [ "$(databricks postgres get-project "projects/$PROJECT" "${DBX[@]}" -o json | jq -r '.status.enable_pg_native_login')" != true ]; then
    log "enabling native Postgres login"
    databricks postgres update-project "projects/$PROJECT" spec.enable_pg_native_login "${DBX[@]}" -o json \
      --json '{"spec": {"enable_pg_native_login": true}}' >/dev/null
  fi
}

# Enforce 2-16 CU / 300 s on the primary endpoint (the production branch can
# default to a 24 h suspend), then read it back.
enforce_endpoint() {
  log "enforcing 2-16 CU, 300 s suspend on $EP"
  databricks postgres update-endpoint "$EP" \
    spec.autoscaling_limit_min_cu,spec.autoscaling_limit_max_cu,spec.suspend_timeout_duration "${DBX[@]}" -o json \
    --json '{"spec": {"endpoint_type": "ENDPOINT_TYPE_READ_WRITE", "autoscaling_limit_min_cu": 2, "autoscaling_limit_max_cu": 16, "suspend_timeout_duration": "300s"}}' >/dev/null
}

check() {
  local j
  j="$(ep_json)"
  jq -c '{endpoint: .name, host: .status.hosts.host, min_cu: .status.autoscaling_limit_min_cu, max_cu: .status.autoscaling_limit_max_cu,
          suspend_timeout: .status.suspend_timeout_duration, no_suspension: (.status.no_suspension // false), state: .status.current_state}' <<<"$j"
  jq -e '.status.autoscaling_limit_min_cu == 2 and .status.autoscaling_limit_max_cu == 16
         and .status.suspend_timeout_duration == "300s" and ((.status.no_suspension // false) == false)' <<<"$j" >/dev/null
}

# OAuth-backed Postgres role for the job's run-as SP (native-sink mode only).
ensure_sp_role() {
  if databricks postgres list-roles "projects/$PROJECT/branches/$BRANCH" "${DBX[@]}" -o json 2>/dev/null \
    | jq -e --arg r "$SP_APP_ID" '(if type == "array" then . else (.roles // []) end)[]
        | select(.status.postgres_role == $r or .spec.postgres_role == $r)' >/dev/null; then
    log "OAuth role for sqllb-bench-sp exists"
    return 0
  fi
  log "creating OAuth role for sqllb-bench-sp ($SP_APP_ID)"
  databricks postgres create-role "projects/$PROJECT/branches/$BRANCH" --role-id "$SP_ROLE_ID" "${DBX[@]}" -o json \
    --json "$(jq -nc --arg r "$SP_APP_ID" '{spec: {identity_type: "SERVICE_PRINCIPAL", postgres_role: $r, auth_method: "LAKEBASE_OAUTH_V1"}}')" >/dev/null
}

# secret_field KEY -> value from the existing secret (empty if none)
secret_field() {
  aws secretsmanager get-secret-value "${AWSA[@]}" --secret-id "$SECRET" --query SecretString --output text 2>/dev/null \
    | jq -r --arg k "$1" '.[$k] // empty' 2>/dev/null || true
}

# The job reads bench_apply's password from a Databricks secret (driver-side dbutils.secrets).
put_dbx_secret() {
  local pw="$1"
  printf '%s' "$pw" | databricks secrets put-secret "$DBX_SCOPE" "$DBX_KEY" "${DBX[@]}"
  databricks secrets put-acl "$DBX_SCOPE" "$SP_APP_ID" READ "${DBX[@]}"
  log "Databricks secret $DBX_SCOPE/$DBX_KEY written; sqllb-bench-sp has READ on scope $DBX_SCOPE"
}

setup_sql() {
  local host apply_pw probe_pw existing
  host="$(ep_host)"
  apply_pw="$(secret_field password)"; [ -n "$apply_pw" ] || apply_pw="$(gen_password)"
  probe_pw="$(secret_field probe_password)"; [ -n "$probe_pw" ] || probe_pw="$(gen_password)"
  existing="$(psql_owner -At -c "SELECT string_agg(rolname, ',') FROM pg_roles WHERE rolname IN ('$APPLY_ROLE','$PROBE_ROLE')" </dev/null)"
  verb() { case ",$existing," in *",$1,"*) echo ALTER ;; *) echo CREATE ;; esac; }
  log "DDL: schema $SCHEMA, tables, roles ($APPLY_ROLE: $(verb $APPLY_ROLE), $PROBE_ROLE: $(verb $PROBE_ROLE)), grants, ownership"
  # Lakebase only accepts plaintext passwords in role DDL (over TLS). The SQL
  # goes to psql on stdin; VERBOSITY=terse keeps statement text out of errors.
  {
    cat <<SQL
CREATE SCHEMA IF NOT EXISTS $SCHEMA;
CREATE TABLE IF NOT EXISTS $SCHEMA.probe (
  probe_id bigint NOT NULL,
  run_id varchar(64) NOT NULL,
  op_seq integer NOT NULL,
  client_sent_utc timestamp(6) NOT NULL,
  db_commit_utc timestamp(6) NOT NULL,
  payload varchar(256),
  PRIMARY KEY (probe_id)
);
CREATE TABLE IF NOT EXISTS $SCHEMA.orders (
  order_id bigint NOT NULL,
  customer_id integer NOT NULL,
  status varchar(16) NOT NULL,
  amount numeric(12,2) NOT NULL,
  note varchar(400),
  version integer NOT NULL,
  updated_utc timestamp(6) NOT NULL,
  PRIMARY KEY (order_id)
);
SQL
    printf "%s ROLE %s WITH LOGIN PASSWORD '%s';\n" "$(verb $APPLY_ROLE)" "$APPLY_ROLE" "$apply_pw"
    printf "%s ROLE %s WITH LOGIN PASSWORD '%s';\n" "$(verb $PROBE_ROLE)" "$PROBE_ROLE" "$probe_pw"
    cat <<SQL
GRANT USAGE, CREATE ON SCHEMA $SCHEMA TO $APPLY_ROLE;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES ON ALL TABLES IN SCHEMA $SCHEMA TO $APPLY_ROLE;
GRANT USAGE ON SCHEMA $SCHEMA TO $PROBE_ROLE;
GRANT SELECT ON ALL TABLES IN SCHEMA $SCHEMA TO $PROBE_ROLE;
ALTER DEFAULT PRIVILEGES IN SCHEMA $SCHEMA GRANT SELECT ON TABLES TO $PROBE_ROLE;
GRANT $APPLY_ROLE TO CURRENT_USER;
ALTER SCHEMA $SCHEMA OWNER TO $APPLY_ROLE;
ALTER TABLE $SCHEMA.probe OWNER TO $APPLY_ROLE;
ALTER TABLE $SCHEMA.orders OWNER TO $APPLY_ROLE;
ALTER DEFAULT PRIVILEGES FOR ROLE $APPLY_ROLE IN SCHEMA $SCHEMA GRANT SELECT ON TABLES TO $PROBE_ROLE;
GRANT USAGE ON SCHEMA $SCHEMA TO "$SP_APP_ID";
GRANT SELECT, INSERT, UPDATE ON $SCHEMA.probe, $SCHEMA.orders TO "$SP_APP_ID";
SQL
  } | psql_owner

  local meta
  meta="$(jq -nc --arg host "$host" --arg ep "$EP" --arg p "$PROJECT" --arg db "$DB" --arg s "$SCHEMA" \
    --arg a "$APPLY_ROLE" --arg r "$PROBE_ROLE" --arg sp "$SP_APP_ID" --arg sc "$DBX_SCOPE" --arg k "$DBX_KEY" '{
      project: $p, branch: "production", endpoint: "primary", endpoint_name: $ep, host: $host, port: 5432,
      database: $db, schema: $s, username: $a, probe_username: $r, ownership: "apply-role-owns-schema-and-tables",
      native_sink_oauth_role: $sp, databricks_secret: {scope: $sc, key: $k},
      jdbc_url: ("jdbc:postgresql://" + $host + ":5432/" + $db + "?sslmode=require")}')"
  # Secret value = meta + passwords, assembled from env so values never hit argv.
  local body
  body="$(_A="$apply_pw" _P="$probe_pw" jq -c '. + {password: env._A, probe_password: env._P}' <<<"$meta")"
  if aws secretsmanager describe-secret "${AWSA[@]}" --secret-id "$SECRET" >/dev/null 2>&1; then
    _B="$body" jq -n --arg id "$SECRET" '{SecretId: $id, SecretString: env._B}' | aws_json secretsmanager put-secret-value >/dev/null
    log "updated secret $SECRET"
  else
    _B="$body" jq -n --arg id "$SECRET" --arg o "$OWNER_TAG" --arg a "$ARCH" '{
      Name: $id, SecretString: env._B,
      Description: "Lakebase sqllb-d3 native roles: bench_apply (D3 RTM foreach writer) and bench_probe (probe harness)",
      Tags: [{Key: "project", Value: "sqllb-bench"}, {Key: "owner", Value: $o}, {Key: "Owner", Value: $o},
             {Key: "architecture", Value: $a}, {Key: "managed_by", Value: "script"}]}' \
      | aws_json secretsmanager create-secret >/dev/null
    log "created secret $SECRET"
  fi
  put_dbx_secret "$apply_pw"
  env_set LAKEBASE_D3_HOST "$host"
  env_set LAKEBASE_D3_APPLY_USER "$APPLY_ROLE"
  env_set LAKEBASE_D3_APPLY_PASSWORD "$apply_pw"
  env_set LAKEBASE_D3_PROBE_USER "$PROBE_ROLE"
  env_set LAKEBASE_D3_PROBE_PASSWORD "$probe_pw"

  local readback
  readback="$(check)" || { log "endpoint readback mismatch: $readback"; return 1; }
  mkdir -p "$(dirname "$OUT")"
  jq -n --argjson m "$meta" --argjson ep "$readback" --arg ts "$(date -u +%FT%TZ)" --arg sec "$SECRET" \
    '$m + {recorded_utc: $ts, secret_name: $sec, endpoint_readback: $ep}' >"$OUT"
  log "wrote $OUT"
}

case "${1:-}" in
  setup)
    ensure_project
    enforce_endpoint
    check >/dev/null || { log "endpoint config did not stick: $(check || true)"; exit 1; }
    ensure_sp_role
    setup_sql
    check
    ;;
  check) check ;;
  sql) psql_owner ;;
  destroy)
    [ "${2:-}" = --yes ] || { echo "destroy needs --yes" >&2; exit 64; }
    databricks postgres delete-project "projects/$PROJECT" --purge "${DBX[@]}" -o json >/dev/null || true
    aws secretsmanager delete-secret "${AWSA[@]}" --secret-id "$SECRET" --force-delete-without-recovery >/dev/null || true
    databricks secrets delete-secret "$DBX_SCOPE" "$DBX_KEY" "${DBX[@]}" >/dev/null 2>&1 || true
    rm -f "$OUT"
    log "deleted project $PROJECT, secret $SECRET and Databricks secret $DBX_SCOPE/$DBX_KEY"
    ;;
  *) echo "usage: $0 {setup|check|sql|destroy --yes}" >&2; exit 64 ;;
esac
