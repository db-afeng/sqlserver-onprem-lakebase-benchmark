#!/usr/bin/env bash
# Check that Databricks serverless reaches SQL Server through the NCC private
# endpoint: a one-off serverless job resolves sqlserver.onprem.sqllb-bench.internal
# and opens TCP 1433. Prints the NETTEST JSON line; exit 0 only if TCP connected.
#   archs/d2/nettest.sh
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

me="$(dbx current-user me -o json | jq -r .userName)"
dir="/Users/$me/sqllb-bench-d2"
dbx workspace mkdirs "$dir"
dbx workspace import "$dir/nettest.py" --file "$D2_DIR/nettest.py" --format AUTO --language PYTHON --overwrite
body="$(jq -n --arg f "/Workspace$dir/nettest.py" --arg h "$SQLSERVER_DOMAIN" '{run_name: "sqllb-bench-d2-nettest",
  tasks: [{task_key: "nettest", spark_python_task: {python_file: $f, parameters: [$h]}, environment_key: "default"}],
  environments: [{environment_key: "default", spec: {client: "4"}}]}')"
task_run="$(dbx jobs submit --json "$body" --timeout 20m -o json | jq -r '.tasks[0].run_id')"
line="$(dbx jobs get-run-output "$task_run" -o json | jq -r '.logs // ""' | grep '^NETTEST ' | tail -1)"
echo "$line"
jq -e '.tcp | any(.ok)' <<<"${line#NETTEST }" >/dev/null
