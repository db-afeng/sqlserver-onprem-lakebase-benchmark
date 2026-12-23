#!/usr/bin/env bash
# Build the X2 Debezium Server image for linux/arm64 and push it to the stack ECR repo.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/../.." && pwd)"
STATE="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
PROFILE="${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}"
REGION="${AWS_REGION_BENCH:-us-west-2}"
OUT="$STATE/outputs/arch-x2.json"

if [ ! -f "$OUT" ]; then
  echo "missing $OUT; apply infra/stacks/arch-x2 and write terraform output first" >&2
  exit 1
fi

REPO="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["ecr_repository_url"]["value"])' "$OUT")"
SHA="$(git -C "$REPO_ROOT" rev-parse HEAD)"
if [ -n "$(git -C "$REPO_ROOT" status --porcelain --untracked-files=no -- archs/x2/image)" ]; then
  SHA="${SHA}-dirty"
fi

aws ecr get-login-password --profile "$PROFILE" --region "$REGION" \
  | docker login --username AWS --password-stdin "${REPO%%/*}" >/dev/null

docker build --platform linux/arm64 \
  -t "$REPO:$SHA" -t "$REPO:latest" "$HERE/image"
docker push "$REPO:$SHA"
docker push "$REPO:latest"

echo "pushed $REPO:$SHA and $REPO:latest"
