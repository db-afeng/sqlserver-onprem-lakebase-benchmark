#!/usr/bin/env bash
# Arch D2 teardown (benchmark phase 6 only). Removes the runtime objects that
# archs/d2/setup.sh created, in dependency order. Then run `terraform destroy`
# in infra/stacks/arch-d2 (NCC, private endpoint rule, binding, UC schemas).
#
#   archs/d2/teardown.sh --yes            synced tables, LFC pipeline, Lakebase catalog,
#                                         UC connection, Lakebase project (purged)
#   archs/d2/teardown.sh --yes --sqlserver   also drop lfc_ingest and the lakeflow utility objects
#
# Refuses while <state>/RUN_IN_PROGRESS exists. Secrets in Secrets Manager and
# the Databricks scope sqllb-bench (shared name) are left alone.
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

[ "${1:-}" = --yes ] || die "destructive: pass --yes"
[ ! -e "$SQLLB_STATE_DIR/RUN_IN_PROGRESS" ] || die "RUN_IN_PROGRESS exists"

"$D2_DIR/control.sh" stop || true

# Teardown only: get-synced-table connects to the Lakebase compute and wakes a
# suspended endpoint, which doesn't matter here (the project is deleted below).
for t in orders probe; do
  if dbx postgres get-synced-table "synced_tables/$LB_CATALOG.$LB_SCHEMA.$t" -o json >/dev/null 2>&1; then
    log "deleting synced table $LB_CATALOG.$LB_SCHEMA.$t"
    dbx postgres delete-synced-table "synced_tables/$LB_CATALOG.$LB_SCHEMA.$t" -o json >/dev/null
  fi
done

pid="$(lfc_pipeline_id)"
if [ -n "$pid" ]; then
  log "deleting LFC pipeline $pid (drops its streaming tables)"
  dbx pipelines delete "$pid"
fi

if dbx postgres get-catalog "catalogs/$LB_CATALOG" -o json >/dev/null 2>&1; then
  log "deleting Lakebase UC catalog $LB_CATALOG"
  dbx postgres delete-catalog "catalogs/$LB_CATALOG" -o json >/dev/null
fi

if dbx connections get "$UC_CONNECTION" -o json >/dev/null 2>&1; then
  log "deleting UC connection $UC_CONNECTION"
  dbx connections delete "$UC_CONNECTION"
fi

if dbx postgres get-project "projects/$LB_PROJECT" -o json >/dev/null 2>&1; then
  log "deleting Lakebase project $LB_PROJECT (purge, so the id is reusable at once)"
  dbx postgres delete-project "projects/$LB_PROJECT" --purge -o json >/dev/null
fi

if [ "${2:-}" = --sqlserver ]; then
  mssql_load_secrets
  log "removing lfc_ingest and lakeflow utility objects from $SRC_DB (CT on the tables stays on)"
  d2_sql_sa "$SRC_DB" <<'SQL'
SET NOCOUNT ON;
EXEC dbo.lakeflowSetupChangeTracking @Mode = N'CLEANUP';
DECLARE @s nvarchar(max) = N'';
SELECT @s += N'DROP ' + CASE type WHEN 'P' THEN N'PROCEDURE' ELSE N'FUNCTION' END + N' dbo.' + QUOTENAME(name) + N'; '
FROM sys.objects WHERE name LIKE N'lakeflow%' AND type IN ('P', 'FN', 'IF', 'TF');
EXEC sp_executesql @s;
IF DATABASE_PRINCIPAL_ID(N'lfc_ingest') IS NOT NULL DROP USER lfc_ingest;
GO
USE master;
IF DATABASE_PRINCIPAL_ID(N'lfc_ingest') IS NOT NULL DROP USER lfc_ingest;
IF SUSER_ID(N'lfc_ingest') IS NOT NULL DROP LOGIN lfc_ingest;
GO
SQL
fi
log "done. Next: cd infra/stacks/arch-d2 && env -u DATABRICKS_WORKSPACE_ID TF_VAR_owner=... terraform destroy"
