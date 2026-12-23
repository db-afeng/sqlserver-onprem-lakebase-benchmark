#!/usr/bin/env bash
# Lakebase target for D4: project sqllb-d4, 2-16 CU, scale-to-zero after 300 s,
# schema bench, target tables, native apply/probe roles, AWS Secrets Manager and
# Databricks secret scope sqllb-bench/lakebase-d4.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../../scripts/lib/env.sh
. "$HERE/../../scripts/lib/env.sh"

ARCH=d4
PROJECT="sqllb-$ARCH"
BRANCH=production
ENDPOINT_ID=primary
EP="projects/$PROJECT/branches/$BRANCH/endpoints/$ENDPOINT_ID"
DB=databricks_postgres
SCHEMA=bench
APPLY_ROLE=bench_apply
PROBE_ROLE=bench_probe
SECRET="sqllb-bench/lakebase/$ARCH"
DBX_SCOPE="sqllb-bench"
DBX_KEY="lakebase-d4"
OWNER_TAG="alex.feng@databricks.com"
DBX=(--profile "${DBX_PROFILE:-sqlserver-lakebase}")
AWSA=(--profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH")
OUT="$SQLLB_STATE_DIR/outputs/lakebase-$ARCH.json"

log() { printf '[lakebase-%s] %s\n' "$ARCH" "$*" >&2; }
ep_json() { databricks postgres get-endpoint "$EP" "${DBX[@]}" -o json; }
ep_host() { ep_json | jq -er '.status.hosts.host'; }

psql_owner() {
  local host user token
  host="$(ep_host)"
  user="$(databricks current-user me "${DBX[@]}" -o json | jq -r .userName)"
  token="$(databricks postgres generate-database-credential "$EP" "${DBX[@]}" -o json | jq -r .token)"
  PGPASSWORD="$token" PGSSLMODE=require PGCONNECT_TIMEOUT=60 PGAPPNAME=sqllb-bench-d4-setup \
    psql -X -q -v ON_ERROR_STOP=1 -v VERBOSITY=terse -h "$host" -U "$user" -d "$DB" "$@"
}

ensure_project() {
  if databricks postgres get-project "projects/$PROJECT" "${DBX[@]}" -o json >/dev/null 2>&1; then
    log "project $PROJECT exists"
  else
    log "creating project $PROJECT"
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

enforce_endpoint() {
  log "enforcing 2-16 CU and 300 s suspend on $EP"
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

secret_field() {
  aws secretsmanager get-secret-value "${AWSA[@]}" --secret-id "$SECRET" --query SecretString --output text 2>/dev/null \
    | jq -r --arg k "$1" '.[$k] // empty' 2>/dev/null || true
}

put_databricks_secret() {
  local body="$1" d
  databricks secrets create-scope "$DBX_SCOPE" "${DBX[@]}" >/dev/null 2>&1 || true
  d="$(umask 077 && mktemp -d)"
  _B="$body" jq -n --arg scope "$DBX_SCOPE" --arg key "$DBX_KEY" \
    '{scope: $scope, key: $key, string_value: env._B}' >"$d/secret.json"
  databricks api post /api/2.0/secrets/put --json @"$d/secret.json" "${DBX[@]}" >/dev/null
  rm -rf "$d"
  log "updated Databricks secret scope $DBX_SCOPE key $DBX_KEY"
}

setup_sql() {
  local host apply_pw probe_pw existing body meta readback
  host="$(ep_host)"
  apply_pw="$(secret_field password)"; [ -n "$apply_pw" ] || apply_pw="$(gen_password)"
  probe_pw="$(secret_field probe_password)"; [ -n "$probe_pw" ] || probe_pw="$(gen_password)"
  existing="$(psql_owner -At -c "SELECT string_agg(rolname, ',') FROM pg_roles WHERE rolname IN ('$APPLY_ROLE','$PROBE_ROLE')" </dev/null)"
  verb() { case ",$existing," in *",$1,"*) echo ALTER ;; *) echo CREATE ;; esac; }
  log "creating/repairing schema, roles, ownership and grants"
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
SQL
  } | psql_owner

  meta="$(jq -nc --arg host "$host" --arg ep "$EP" --arg p "$PROJECT" --arg db "$DB" --arg s "$SCHEMA" \
    --arg a "$APPLY_ROLE" --arg r "$PROBE_ROLE" '{
      project: $p, branch: "production", endpoint: "primary", endpoint_name: $ep, host: $host, port: 5432,
      database: $db, schema: $s, username: $a, probe_username: $r, ownership: "apply-role-owns-tables",
      jdbc_url: ("jdbc:postgresql://" + $host + ":5432/" + $db + "?sslmode=require")}')"
  body="$(_A="$apply_pw" _P="$probe_pw" jq -c '. + {password: env._A, probe_password: env._P}' <<<"$meta")"
  if aws secretsmanager describe-secret "${AWSA[@]}" --secret-id "$SECRET" >/dev/null 2>&1; then
    _B="$body" jq -n --arg id "$SECRET" '{SecretId: $id, SecretString: env._B}' | aws_json secretsmanager put-secret-value >/dev/null
    log "updated secret $SECRET"
  else
    _B="$body" jq -n --arg id "$SECRET" --arg o "$OWNER_TAG" --arg a "$ARCH" '{
      Name: $id, SecretString: env._B,
      Description: "Lakebase sqllb-d4 native roles: bench_apply (Spark foreachBatch) and bench_probe (probe harness)",
      Tags: [{Key: "project", Value: "sqllb-bench"}, {Key: "owner", Value: $o}, {Key: "Owner", Value: $o},
             {Key: "architecture", Value: $a}, {Key: "managed_by", Value: "script"}]}' \
      | aws_json secretsmanager create-secret >/dev/null
    log "created secret $SECRET"
  fi
  put_databricks_secret "$body"
  env_set LAKEBASE_D4_HOST "$host"
  env_set LAKEBASE_D4_APPLY_USER "$APPLY_ROLE"
  env_set LAKEBASE_D4_APPLY_PASSWORD "$apply_pw"
  env_set LAKEBASE_D4_PROBE_USER "$PROBE_ROLE"
  env_set LAKEBASE_D4_PROBE_PASSWORD "$probe_pw"
  readback="$(check)" || { log "endpoint readback mismatch: $readback"; return 1; }
  mkdir -p "$(dirname "$OUT")"
  jq -n --argjson m "$meta" --argjson ep "$readback" --arg ts "$(date -u +%FT%TZ)" --arg sec "$SECRET" \
    --arg scope "$DBX_SCOPE" --arg key "$DBX_KEY" \
    '$m + {recorded_utc: $ts, secret_name: $sec, databricks_secret_scope: $scope, databricks_secret_key: $key, endpoint_readback: $ep}' >"$OUT"
  log "wrote $OUT"
}

case "${1:-}" in
  setup)
    ensure_project
    enforce_endpoint
    check >/dev/null || { log "endpoint config did not stick: $(check || true)"; exit 1; }
    setup_sql
    check
    ;;
  check) check ;;
  sql) psql_owner ;;
  destroy)
    [ "${2:-}" = --yes ] || { echo "destroy needs --yes" >&2; exit 64; }
    databricks postgres delete-project "projects/$PROJECT" --purge "${DBX[@]}" -o json >/dev/null || true
    aws secretsmanager delete-secret "${AWSA[@]}" --secret-id "$SECRET" --force-delete-without-recovery >/dev/null || true
    rm -f "$OUT"
    log "deleted project $PROJECT and secret $SECRET"
    ;;
  *) echo "usage: $0 {setup|check|sql|destroy --yes}" >&2; exit 64 ;;
esac

