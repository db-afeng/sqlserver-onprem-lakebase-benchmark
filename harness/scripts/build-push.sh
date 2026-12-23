#!/usr/bin/env bash
# Build the probe agent image for linux/arm64 and push it to the harness ECR repo (:<sha> and :latest).
# Reads the repo URL from <state>/outputs/harness.json. Prints no secrets (ECR token goes via stdin).
set -euo pipefail
HERE="$(cd "$(dirname "$0")/.." && pwd)"
STATE="${SQLLB_STATE_DIR:-/Users/alex.feng/Documents/db-projects/sqllb-bench-state}"
PROFILE="${AWS_PROFILE_NAME:-aws-sandbox-field-eng_databricks-sandbox-admin}"
REGION="${AWS_REGION:-us-west-2}"
REPO="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["ecr_repository_url"]["value"])' "$STATE/outputs/harness.json")"
SHA="$(git -C "$HERE" rev-parse HEAD)"
if [ -n "$(git -C "$HERE" status --porcelain --untracked-files=no -- .)" ]; then SHA="${SHA}-dirty"; fi
aws ecr get-login-password --profile "$PROFILE" --region "$REGION" \
  | docker login --username AWS --password-stdin "${REPO%%/*}" >/dev/null
docker buildx build --platform linux/arm64 --provenance=false \
  --build-arg "HARNESS_VERSION=$SHA" -t "$REPO:$SHA" -t "$REPO:latest" --push "$HERE"
echo "pushed $REPO:$SHA (and :latest)"
