#!/usr/bin/env bash
# Control helper for the "on-prem" SQL Server + cloudflared on the Mac
# (compose project sqllb-onprem, onprem/compose.yaml).
#
#   scripts/onprem.sh up                  preflight, then start containers (generates missing
#                                         passwords into .env on first run), init DBs, keep-awake on
#   scripts/onprem.sh preflight           refuse (exit 1) if a native macOS cloudflared is attached
#                                         to the tunnel or installed as a launchd service, more than
#                                         one connector serves it, or the Cloudflare account fails
#                                         the Free-plan check (status.sh plan --pre-start)
#   scripts/onprem.sh down                stop and remove containers (named volume kept),
#                                         keep-awake off
#   scripts/onprem.sh status              containers, SQL Server/Agent, capture job, tunnel
#   scripts/onprem.sh init                (re)run the idempotent init scripts in onprem/sql
#   scripts/onprem.sh pollinginterval N   set the bench_cdc capture job pollinginterval (s)
#   scripts/onprem.sh sql [DB] < f.sql    run T-SQL as sa (stdin)
#   scripts/onprem.sh secrets             mirror bench_reader/bench_writer creds to AWS
#                                         Secrets Manager (sqllb-bench/sqlserver/*)
#   scripts/onprem.sh keepawake {on|off|status}
#   scripts/onprem.sh proof [N]           write N (default 1000) rows to both DBs and
#                                         check CDC + CHANGETABLE capture them
#   scripts/onprem.sh logbackup           BACKUP LOG bench_cdc (FULL recovery: keeps the log bounded)
#   scripts/onprem.sh record              write <state>/outputs/onprem.json (versions, host, PIDs)
#   scripts/onprem.sh reset --yes         DROP both databases and re-init (destructive)
#
# Secrets are read from the main checkout's .env at runtime (scripts/lib/env.sh),
# passed to containers and tools via the environment or files (never argv) and
# never printed.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib/env.sh
. "$HERE/lib/env.sh"
# shellcheck source=lib/mssql.sh
. "$HERE/lib/mssql.sh"

COMPOSE_FILE="$SQLLB_REPO_ROOT/onprem/compose.yaml"
SQL_DIR="$SQLLB_REPO_ROOT/onprem/sql"
OUT_DIR="$SQLLB_STATE_DIR/outputs"
RUN_DIR="$SQLLB_STATE_DIR/onprem"
CAFF_PID_FILE="$RUN_DIR/caffeinate.pid"
mkdir -p "$OUT_DIR" "$RUN_DIR"

log() { printf '[onprem] %s\n' "$*" >&2; }

load_secrets() { mssql_load_secrets; }

ensure_passwords() {
  load_secrets
  local k
  for k in MSSQL_SA_PASSWORD MSSQL_BENCH_READER_PASSWORD MSSQL_BENCH_WRITER_PASSWORD; do
    if [ -z "${!k:-}" ]; then
      env_set "$k" "$(gen_password)"
      log "generated $k (stored in .env, not printed)"
    fi
  done
  load_secrets
  env_require MSSQL_SA_PASSWORD MSSQL_BENCH_READER_PASSWORD MSSQL_BENCH_WRITER_PASSWORD CLOUDFLARE_TUNNEL_TOKEN
}

compose() { docker compose -f "$COMPOSE_FILE" "$@"; }

wait_healthy() {
  local _ st
  for _ in $(seq 1 60); do
    st="$(docker inspect -f '{{.State.Health.Status}}' "$MSSQL_CONTAINER" 2>/dev/null || echo missing)"
    [ "$st" = "healthy" ] && { log "sqlserver healthy"; return 0; }
    sleep 5
  done
  log "sqlserver not healthy after 5 min (status: $st)"; return 1
}

wait_agent() {
  local _ v
  for _ in $(seq 1 30); do
    v="$(sql_sa master -Q "SET NOCOUNT ON; SELECT status_desc FROM sys.dm_server_services WHERE servicename LIKE 'SQL Server Agent%'" 2>/dev/null | tr -d '[:space:]' || true)"
    [ "$v" = "Running" ] && { log "SQL Server Agent running"; return 0; }
    sleep 5
  done
  log "SQL Server Agent not running (status: ${v:-unknown})"; return 1
}

cmd_init() {
  load_secrets
  docker exec "$MSSQL_CONTAINER" mkdir -p /var/opt/mssql/backup
  wait_agent
  local f
  for f in 00-server.sql 10-databases.sql; do log "run $f"; sql_sa master <"$SQL_DIR/$f"; done
  for db in bench_cdc bench_ct; do log "run 20-tables.sql ($db)"; sql_sa master -v DB="$db" <"$SQL_DIR/20-tables.sql"; done
  for f in 30-cdc.sql 31-ct.sql 40-grants.sql; do log "run $f"; sql_sa master <"$SQL_DIR/$f"; done
  log "run 35-capture-job.sql (keep current pollinginterval)"
  sql_sa master -v CDC_POLLING_INTERVAL=-1 <"$SQL_DIR/35-capture-job.sql"
}

cmd_pollinginterval() {
  local n="${1:?usage: onprem.sh pollinginterval SECONDS}"
  [[ "$n" =~ ^[0-9]+$ ]] || { echo "pollinginterval must be a non-negative integer" >&2; exit 1; }
  load_secrets
  sql_sa master -v CDC_POLLING_INTERVAL="$n" <"$SQL_DIR/35-capture-job.sql"
}

caff_running() {
  [ -f "$CAFF_PID_FILE" ] && kill -0 "$(cat "$CAFF_PID_FILE")" 2>/dev/null \
    && [[ "$(ps -p "$(cat "$CAFF_PID_FILE")" -o comm=)" == *caffeinate* ]]
}

cmd_keepawake() {
  case "${1:-status}" in
    on)
      if caff_running; then log "caffeinate already running (pid $(cat "$CAFF_PID_FILE"))"; return; fi
      # Detached session so it outlives this shell. -d display, -i idle, -m disk,
      # -s system (on AC power), -u user-active: the Mac (and Docker) stay awake.
      python3 -I -c 'import subprocess,sys; p=subprocess.Popen(["caffeinate","-dimsu"],stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True); print(p.pid)' >"$CAFF_PID_FILE"
      log "caffeinate -dimsu started (pid $(cat "$CAFF_PID_FILE"))" ;;
    off)
      if caff_running; then kill "$(cat "$CAFF_PID_FILE")"; log "caffeinate stopped"; else log "caffeinate not running"; fi
      rm -f "$CAFF_PID_FILE" ;;
    status)
      if caff_running; then echo "keepawake: on (caffeinate pid $(cat "$CAFF_PID_FILE"))"; else echo "keepawake: off"; fi ;;
    *) echo "usage: onprem.sh keepawake {on|off|status}" >&2; exit 1 ;;
  esac
}

# Two read-only checks, both run before anything starts (so --pre-start: the
# Docker cloudflared and the relay may not be running yet):
# 1. The Docker cloudflared must be the tunnel's only connector (docs/02 §8). A
#    native macOS one can't reach 172.28.0.10 and blackholes part of the
#    traffic, so refuse while one is attached or its launchd service is installed.
# 2. The Cloudflare account must still be within the Free plan
#    (status.sh plan; scripts/cloudflare/README.md, "Staying on the Free plan").
cmd_preflight() {
  if ! "$HERE/cloudflare/status.sh" connectors --pre-start; then
    log "REFUSING to start: the tunnel connector check failed (above). For a native macOS cloudflared, see"
    log "  scripts/cloudflare/README.md, section C (sudo cloudflared service uninstall), then check with"
    log "  scripts/cloudflare/status.sh connectors."
    return 1
  fi
  log "preflight ok: no native cloudflared connector or launchd service, at most one connector"
  if ! "$HERE/cloudflare/status.sh" plan --pre-start; then
    log "REFUSING to start: the Cloudflare account failed the Free-plan check (above)."
    log "  Fix each FAIL (scripts/cloudflare/README.md, \"Staying on the Free plan\"), then re-run."
    return 1
  fi
  log "preflight ok: Cloudflare account within the Free plan"
}

cmd_up() {
  cmd_preflight || exit 1
  ensure_passwords
  log "docker compose up (project sqllb-onprem)"
  compose up -d
  wait_healthy
  cmd_init
  cmd_keepawake on
  cmd_record
  cmd_status
}

cmd_down() {
  load_secrets
  compose down
  cmd_keepawake off
}

cmd_status() {
  load_secrets
  echo "== containers"
  docker ps -a --filter "label=com.docker.compose.project=sqllb-onprem" \
    --format '{{.Names}}\t{{.Status}}\t{{.Image}}'
  if [ "$(docker inspect -f '{{.State.Running}}' "$MSSQL_CONTAINER" 2>/dev/null)" = "true" ]; then
    echo "== sql server"
    sql_sa master -Q "SET NOCOUNT ON;
      SELECT CONCAT('version: ', CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(64)), ' ', CAST(SERVERPROPERTY('ProductLevel') AS nvarchar(64)),
                    ' ', CAST(SERVERPROPERTY('ProductUpdateLevel') AS nvarchar(64)), ' ', CAST(SERVERPROPERTY('Edition') AS nvarchar(128)));
      SELECT CONCAT(servicename, ': ', status_desc) FROM sys.dm_server_services;
      SELECT CONCAT(name, ': cdc=', is_cdc_enabled, ' recovery=', recovery_model_desc,
                    ' ct=', CASE WHEN ct.database_id IS NULL THEN 0 ELSE 1 END,
                    CASE WHEN ct.database_id IS NULL THEN '' ELSE CONCAT(' ct_retention=', ct.retention_period, ' ', ct.retention_period_units_desc COLLATE DATABASE_DEFAULT) END)
        FROM sys.databases d LEFT JOIN sys.change_tracking_databases ct ON ct.database_id = d.database_id
        WHERE name IN ('bench_cdc','bench_ct');" || true
    sql_sa master -Q "SET NOCOUNT ON;
      SELECT CONCAT('capture job: pollinginterval=', c.pollinginterval, 's maxtrans=', c.maxtrans, ' maxscans=', c.maxscans,
                    ' running=', CASE WHEN ja.start_execution_date IS NOT NULL AND ja.stop_execution_date IS NULL THEN 1 ELSE 0 END)
      FROM msdb.dbo.cdc_jobs c
      JOIN msdb.dbo.sysjobs j ON j.job_id = c.job_id
      LEFT JOIN msdb.dbo.sysjobactivity ja ON ja.job_id = j.job_id
        AND ja.session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)
      WHERE c.database_id = DB_ID('bench_cdc') AND c.job_type = 'capture';" || true
  fi
  echo "== tunnel connectors (onprem-sqlserver)"
  if [ -x "$SQLLB_REPO_ROOT/scripts/cloudflare/status.sh" ]; then
    "$SQLLB_REPO_ROOT/scripts/cloudflare/status.sh" connectors || true
  fi
  echo "== keepawake"
  cmd_keepawake status
}

cmd_sql() {
  load_secrets
  sql_sa "${1:-master}"
}

cmd_logbackup() {
  load_secrets
  local ts; ts="$(date -u +%Y%m%dT%H%M%SZ)"
  sql_sa master -Q "BACKUP LOG bench_cdc TO DISK = N'/var/opt/mssql/backup/bench_cdc_log_$ts.trn' WITH INIT, COMPRESSION;"
  # Keep two days of log backups (DMS may read them if it falls behind the active log).
  docker exec "$MSSQL_CONTAINER" find /var/opt/mssql/backup -name 'bench_cdc_log_*.trn' -mtime +2 -delete
}

cmd_reset() {
  [ "${1:-}" = "--yes" ] || { echo "reset drops bench_cdc and bench_ct. Re-run with --yes." >&2; exit 1; }
  [ ! -e "$SQLLB_STATE_DIR/RUN_IN_PROGRESS" ] || { echo "RUN_IN_PROGRESS exists; refusing to reset" >&2; exit 1; }
  load_secrets
  sql_sa master -Q "
    IF DB_ID('bench_cdc') IS NOT NULL BEGIN
      USE bench_cdc; IF (SELECT is_cdc_enabled FROM sys.databases WHERE name='bench_cdc')=1 EXEC sys.sp_cdc_disable_db;
      USE master; ALTER DATABASE bench_cdc SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE bench_cdc; END
    IF DB_ID('bench_ct') IS NOT NULL BEGIN
      ALTER DATABASE bench_ct SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE bench_ct; END"
  cmd_init
}

# Record SQL Server version, Agent/capture state, emulation, host + Docker spec and
# the keep-awake PID in <state>/outputs/onprem.json (docs/02 §6 "host").
cmd_record() {
  load_secrets
  local out="$OUT_DIR/onprem.json" q ver agent pi running emu caff proof
  q="SET NOCOUNT ON; SELECT CONCAT(CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(64)), '|',
       CAST(SERVERPROPERTY('ProductUpdateLevel') AS nvarchar(64)), '|', CAST(SERVERPROPERTY('Edition') AS nvarchar(128)));"
  ver="$(sql_sa master -Q "$q" </dev/null | head -1)"
  agent="$(sql_val sa master "SELECT status_desc FROM sys.dm_server_services WHERE servicename LIKE 'SQL Server Agent%';")"
  pi="$(sql_val sa master "SELECT pollinginterval FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID('bench_cdc') AND job_type = 'capture';")"
  running="$(sql_val sa master "SELECT COUNT(*) FROM msdb.dbo.sysjobs j JOIN msdb.dbo.sysjobactivity ja ON ja.job_id = j.job_id
    WHERE j.name = 'cdc.bench_cdc_capture' AND ja.session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)
      AND ja.start_execution_date IS NOT NULL AND ja.stop_execution_date IS NULL;")"
  # The amd64 sqlservr process's interpreter in the Docker VM: /run/rosetta/rosetta or qemu.
  emu="$(docker run --rm --pid=host --privileged alpine sh -c 'p=$(pgrep -f /opt/mssql/bin/sqlservr | head -1); readlink /proc/$p/exe' 2>/dev/null || echo unknown)"
  caff="null"; caff_running && caff="$(cat "$CAFF_PID_FILE")"
  proof="null"; [ -f "$OUT_DIR/onprem-capture-proof.json" ] && proof="$(cat "$OUT_DIR/onprem-capture-proof.json")"
  jq -n --arg ts "$(date -u +%FT%TZ)" --arg ver "$ver" --arg agent "$agent" --argjson pi "${pi:-null}" \
    --argjson running "${running:-0}" --arg emu "$emu" --argjson caff "$caff" --argjson proof "$proof" \
    --arg img "$(docker inspect -f '{{.Config.Image}}' "$MSSQL_CONTAINER")" \
    --arg digest "$(docker image inspect "$(docker inspect -f '{{.Image}}' "$MSSQL_CONTAINER")" -f '{{index .RepoDigests 0}}')" \
    --arg cfimg "$(docker inspect -f '{{.Config.Image}}' sqllb-cloudflared 2>/dev/null || echo none)" \
    --arg model "$(sysctl -n hw.model)" --arg chip "$(sysctl -n machdep.cpu.brand_string)" \
    --argjson ncpu "$(sysctl -n hw.ncpu)" --argjson pcores "$(sysctl -n hw.perflevel0.physicalcpu 2>/dev/null || echo null)" \
    --argjson ecores "$(sysctl -n hw.perflevel1.physicalcpu 2>/dev/null || echo null)" \
    --argjson memb "$(sysctl -n hw.memsize)" --arg macos "$(sw_vers -productVersion) ($(sw_vers -buildVersion))" \
    --arg dd "$(docker version --format '{{.Server.Platform.Name}}')" --arg engine "$(docker version --format '{{.Server.Version}}')" \
    --argjson vmcpu "$(docker info --format '{{.NCPU}}')" --argjson vmmem "$(docker info --format '{{.MemTotal}}')" \
    --arg kernel "$(docker info --format '{{.KernelVersion}}')" '{
    recorded_utc: $ts,
    sqlserver: {
      version: ($ver | split("|")[0]), cu: ($ver | split("|")[1]), edition: ($ver | split("|")[2]),
      image: $img, image_digest: $digest, platform: "linux/amd64",
      emulation: (if ($emu | test("rosetta")) then "rosetta" elif ($emu | test("qemu")) then "qemu" else "unknown" end),
      emulation_interpreter: $emu,
      container: "sqllb-sqlserver", ip: "172.28.0.10", port: 1433, local_port: "127.0.0.1:1433",
      memory_limit_mb: 4096, agent_status: $agent,
      bench_cdc: {cdc: true, recovery: "FULL", capture_job_pollinginterval_s: $pi, capture_job_running: ($running > 0)},
      bench_ct: {change_tracking: true, retention: "2 DAYS", auto_cleanup: true}
    },
    cloudflared: {image: $cfimg, container: "sqllb-cloudflared", ip: "172.28.0.20", protocol: "http2", tunnel: "onprem-sqlserver"},
    host: {
      machine: $model, chip: $chip, cpu_cores: $ncpu, performance_cores: $pcores, efficiency_cores: $ecores,
      memory_gb: ($memb / 1073741824 | floor), macos: $macos,
      docker: {desktop: $dd, engine: $engine, vm_cpus: $vmcpu, vm_memory_gib: (($vmmem / 1073741824 * 100 | floor) / 100),
               vm_kernel: $kernel, amd64_emulation: "rosetta (binfmt /run/rosetta/rosetta)"}
    },
    keepawake: {command: "caffeinate -dimsu", pid: $caff, managed_by: "scripts/onprem.sh keepawake {on|off}"},
    capture_proof: $proof
  }' >"$out"
  log "wrote $out"
  jq -c '{sqlserver: (.sqlserver | {version, cu, edition, emulation, agent_status, bench_cdc}), keepawake}' "$out"
}

# Mirror the credentials cloud-side capture/harness components need. JSON shape
# follows the AWS DMS / RDS secret convention (username, password, host, port).
# jq reads the password from the environment (env[$pwvar]; env_load exported it)
# and the request reaches the AWS CLI as a 0600 input file (aws_json), so no
# secret value is ever on a process's argv.
cmd_secrets() {
  load_secrets
  env_require MSSQL_BENCH_READER_PASSWORD MSSQL_BENCH_WRITER_PASSWORD
  local name user pwvar desc
  # shellcheck disable=SC2016 # jq program text; $u/$pwvar are jq variables
  local def_secret='def secret: {engine: "sqlserver", host: "172.28.0.10", port: 1433, username: $u,
    password: env[$pwvar], dbname_cdc: "bench_cdc", dbname_ct: "bench_ct",
    jdbc_options: "encrypt=true;trustServerCertificate=true"} | tojson;'
  for user in bench_reader bench_writer; do
    name="sqllb-bench/sqlserver/${user//_/-}"
    if [ "$user" = bench_reader ]; then pwvar=MSSQL_BENCH_READER_PASSWORD; desc="SQL Server capture login (Debezium, DMS, LFC)"
    else pwvar=MSSQL_BENCH_WRITER_PASSWORD; desc="SQL Server writer login (probe harness, workload)"; fi
    if aws secretsmanager describe-secret --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" --secret-id "$name" >/dev/null 2>&1; then
      jq -nc --arg id "$name" --arg u "$user" --arg pwvar "$pwvar" "$def_secret"'
          {SecretId: $id, SecretString: secret}' \
        | aws_json secretsmanager put-secret-value >/dev/null
      log "updated $name"
    else
      jq -nc --arg n "$name" --arg d "$desc" --arg u "$user" --arg pwvar "$pwvar" "$def_secret"'
          {Name: $n, Description: $d, SecretString: secret,
           Tags: [{Key: "project", Value: "sqllb-bench"}, {Key: "owner", Value: "alex.feng@databricks.com"},
                  {Key: "Owner", Value: "alex.feng@databricks.com"}, {Key: "architecture", Value: "shared"},
                  {Key: "managed_by", Value: "script"}]}' \
        | aws_json secretsmanager create-secret >/dev/null
      log "created $name"
    fi
  done
}

case "${1:-}" in
  up) cmd_up ;;
  preflight) cmd_preflight ;;
  down) cmd_down ;;
  status) cmd_status ;;
  init) cmd_init ;;
  pollinginterval) cmd_pollinginterval "${2:-}" ;;
  sql) cmd_sql "${2:-master}" ;;
  secrets) cmd_secrets ;;
  keepawake) cmd_keepawake "${2:-status}" ;;
  proof) exec "$SQLLB_REPO_ROOT/scripts/onprem-proof.sh" "${2:-1000}" ;;
  logbackup) cmd_logbackup ;;
  record) cmd_record ;;
  reset) cmd_reset "${2:-}" ;;
  *) sed -n '2,28p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
