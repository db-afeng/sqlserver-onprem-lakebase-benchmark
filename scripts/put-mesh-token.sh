#!/usr/bin/env bash
# Store the Cloudflare Mesh node enrollment token in SSM Parameter Store
# (SecureString) so the AWS Mesh relay can enroll itself at boot.
# Reads CLOUDFLARE_MESH_NODE_TOKEN from the main checkout's .env (works from any
# worktree; override with ENV_FILE). Never prints the token or puts it on argv:
# jq reads it from the environment (env.CLOUDFLARE_MESH_NODE_TOKEN, exported by
# env_load) and the request reaches the AWS CLI as a 0600 JSON input file
# (aws_json in scripts/lib/env.sh).
set -euo pipefail

# shellcheck source=lib/env.sh
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/env.sh"
PARAM="${MESH_TOKEN_PARAM:-/sqllb-bench/cloudflare/mesh-node-token}"

env_load CLOUDFLARE_MESH_NODE_TOKEN
if [ -z "$CLOUDFLARE_MESH_NODE_TOKEN" ]; then
  echo "CLOUDFLARE_MESH_NODE_TOKEN is empty in $ENV_FILE" >&2
  exit 1
fi

# put-parameter can't set tags together with Overwrite, so tag in a second call.
jq -n --arg name "$PARAM" \
  '{Name: $name, Value: env.CLOUDFLARE_MESH_NODE_TOKEN, Type: "SecureString", Overwrite: true,
    Description: "Cloudflare Mesh node enrollment token (sqllb-bench)"}' \
  | aws_json ssm put-parameter >/dev/null
aws ssm add-tags-to-resource --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" \
  --resource-type Parameter --resource-id "$PARAM" \
  --tags Key=project,Value=sqllb-bench Key=owner,Value=alex.feng@databricks.com Key=Owner,Value=alex.feng@databricks.com \
  Key=architecture,Value=shared Key=managed_by,Value=script >/dev/null

echo "stored token in SSM parameter $PARAM ($AWS_REGION_BENCH)"
