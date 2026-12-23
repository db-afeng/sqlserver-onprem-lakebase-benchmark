#!/usr/bin/env bash
# Store the Cloudflare Mesh node enrollment token in SSM Parameter Store
# (SecureString) so the AWS Mesh relay can enroll itself at boot.
# Reads CLOUDFLARE_MESH_NODE_TOKEN from .env; never prints it or puts it on argv.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROFILE="${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}"
REGION="${AWS_REGION_BENCH:-us-west-2}"
PARAM="${MESH_TOKEN_PARAM:-/sqllb-bench/cloudflare/mesh-node-token}"

TOKEN="$(grep -E '^CLOUDFLARE_MESH_NODE_TOKEN=' "$ROOT/.env" | head -1 | cut -d= -f2- | sed -e 's/^"//' -e 's/"$//')"
if [ -z "$TOKEN" ]; then
  echo "CLOUDFLARE_MESH_NODE_TOKEN is empty in .env" >&2
  exit 1
fi

jq -n --arg name "$PARAM" --arg value "$TOKEN" \
  '{Name: $name, Value: $value, Type: "SecureString", Overwrite: true, Description: "Cloudflare Mesh node enrollment token (sqllb-bench)"}' \
  | aws ssm put-parameter --profile "$PROFILE" --region "$REGION" --cli-input-json file:///dev/stdin >/dev/null

echo "stored token in SSM parameter $PARAM ($REGION)"
