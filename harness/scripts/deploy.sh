#!/usr/bin/env bash
# Build + push the probe agent image, then re-apply infra/stacks/harness so the task definition pins the new
# image BY DIGEST (contract §9), and refresh <state>/outputs/harness.json. Prints no secrets.
set -euo pipefail
HERE="$(cd "$(dirname "$0")/.." && pwd)"
STACK="$HERE/../infra/stacks/harness"
STATE="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
export TF_VAR_owner="${TF_VAR_owner:-alex.feng@databricks.com}"
"$HERE/scripts/build-push.sh"
terraform -chdir="$STACK" init -input=false >/dev/null
terraform -chdir="$STACK" apply -input=false -auto-approve
terraform -chdir="$STACK" output -json > "$STATE/outputs/harness.json"
echo "task definition image: $(terraform -chdir="$STACK" output -raw image)"
