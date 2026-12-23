# shellcheck shell=bash
# sqlcmd helpers for the on-prem SQL Server container. Source after env.sh.
# Passwords travel as environment variables into `docker exec -e NAME` (which
# copies the value from this environment, so it never appears on argv) and are
# read by sqlcmd from SQLCMDPASSWORD / scripting variables.

MSSQL_CONTAINER="${MSSQL_CONTAINER:-sqllb-sqlserver}"
SQLCMD="${SQLCMD:-/opt/mssql-tools18/bin/sqlcmd}"

mssql_load_secrets() {
  env_load MSSQL_SA_PASSWORD MSSQL_BENCH_READER_PASSWORD MSSQL_BENCH_WRITER_PASSWORD CLOUDFLARE_TUNNEL_TOKEN
}

# sqlcmd_as USER DB [extra sqlcmd args...] < script
sqlcmd_as() {
  local user="$1" db="$2" pw
  shift 2
  case "$user" in
    sa) pw="$MSSQL_SA_PASSWORD" ;;
    bench_reader) pw="$MSSQL_BENCH_READER_PASSWORD" ;;
    bench_writer) pw="$MSSQL_BENCH_WRITER_PASSWORD" ;;
    *) echo "unknown user $user" >&2; return 1 ;;
  esac
  SQLCMDPASSWORD="$pw" BENCH_READER_PASSWORD="$MSSQL_BENCH_READER_PASSWORD" BENCH_WRITER_PASSWORD="$MSSQL_BENCH_WRITER_PASSWORD" \
    docker exec -i -e SQLCMDPASSWORD -e BENCH_READER_PASSWORD -e BENCH_WRITER_PASSWORD "$MSSQL_CONTAINER" \
    "$SQLCMD" -C -S localhost -U "$user" -d "$db" -b -I -W -h -1 "$@"
}

sql_sa() { sqlcmd_as sa "${1:-master}" "${@:2}"; }

# sql_val USER DB QUERY -> first output line, whitespace-trimmed
sql_val() {
  sqlcmd_as "$1" "$2" -Q "SET NOCOUNT ON; $3" </dev/null | head -1 | tr -d '[:space:]'
}
