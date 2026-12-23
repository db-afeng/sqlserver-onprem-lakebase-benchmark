#!/usr/bin/env bash
# Idempotently ensure the shared benchmark service principal (docs/02 §8):
#   - workspace SP "sqllb-bench-sp" with the workspace-access entitlement
#   - an OAuth M2M secret, stored in AWS Secrets Manager sqllb-bench/databricks/sp
#     (JSON: client_id, client_secret, sp_id, display_name, workspace_url, secret_id)
#     and in the main checkout's .env (DATABRICKS_SP_CLIENT_ID / DATABRICKS_SP_CLIENT_SECRET)
#
# Re-running it reuses the stored secret if it still mints an OAuth token for the SP;
# only otherwise does it create a new secret. Secret values never reach argv or stdout.
#
#   scripts/databricks/ensure-sp.sh          # ensure, then print a one-line JSON summary (no secrets)
#   scripts/databricks/ensure-sp.sh check    # only verify the stored secret mints a token
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/env.sh
. "$HERE/../lib/env.sh"

DBX_PROFILE="${DBX_PROFILE:-sqlserver-lakebase}"
SP_NAME="${SP_NAME:-sqllb-bench-sp}"
SM_NAME="${SM_NAME:-sqllb-bench/databricks/sp}"
AWS_ARGS=(--profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH")

log() { printf '%s ensure-sp: %s\n' "$(date -u +%FT%TZ)" "$*" >&2; }

workspace_url() {
  databricks auth env --profile "$DBX_PROFILE" 2>/dev/null | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["env"]["DATABRICKS_HOST"].rstrip("/"))'
}

# find_sp -> prints "<id> <applicationId>" or nothing
find_sp() {
  databricks service-principals list --profile "$DBX_PROFILE" -o json --filter "displayName eq '$SP_NAME'" |
    python3 -I -c 'import json,sys; a=json.load(sys.stdin) or []; print(a[0]["id"] + " " + a[0]["applicationId"] if a else "")'
}

# token_ok <workspace_url>: reads client_id/client_secret JSON on stdin, exit 0 if an OAuth token is minted.
token_ok() {
  python3 -I -c '
import base64, json, sys, urllib.request, urllib.parse
host = sys.argv[1]
c = json.load(sys.stdin)
req = urllib.request.Request(host + "/oidc/v1/token",
    data=urllib.parse.urlencode({"grant_type": "client_credentials", "scope": "all-apis"}).encode(),
    headers={"Authorization": "Basic " + base64.b64encode((c["client_id"] + ":" + c["client_secret"]).encode()).decode(),
             "Content-Type": "application/x-www-form-urlencoded"})
try:
    with urllib.request.urlopen(req, timeout=20) as r:
        ok = "access_token" in json.load(r)
except Exception as e:
    print("token check failed: " + type(e).__name__, file=sys.stderr)
    ok = False
sys.exit(0 if ok else 1)
' "$1"
}

sm_get() {
  aws secretsmanager get-secret-value "${AWS_ARGS[@]}" --secret-id "$SM_NAME" --query SecretString --output text 2>/dev/null
}

main() {
  local mode="${1:-ensure}" host sp sp_id app_id stored tmp
  host="$(workspace_url)"
  sp="$(find_sp)"

  if [ "$mode" = check ]; then
    [ -n "$sp" ] || { log "SP $SP_NAME not found"; exit 1; }
    stored="$(sm_get || true)"
    [ -n "$stored" ] || { log "no secret in $SM_NAME"; exit 1; }
    printf '%s' "$stored" | token_ok "$host" && log "stored secret mints a token" && exit 0
    exit 1
  fi

  if [ -z "$sp" ]; then
    log "creating service principal $SP_NAME"
    databricks service-principals create --profile "$DBX_PROFILE" -o json \
      --json "{\"displayName\":\"$SP_NAME\",\"active\":true,\"entitlements\":[{\"value\":\"workspace-access\"}]}" >/dev/null
    sp="$(find_sp)"
  fi
  sp_id="${sp%% *}"
  app_id="${sp##* }"
  log "SP id=$sp_id applicationId=$app_id"

  # Ensure workspace-access (patch is a no-op if already present).
  databricks service-principals patch "$sp_id" --profile "$DBX_PROFILE" --json \
    '{"schemas":["urn:ietf:params:scim:api:messages:2.0:PatchOp"],"Operations":[{"op":"add","path":"entitlements","value":[{"value":"workspace-access"}]}]}' >/dev/null

  stored="$(sm_get || true)"
  if [ -n "$stored" ] &&
    [ "$(printf '%s' "$stored" | python3 -I -c 'import json,sys; print(json.load(sys.stdin).get("client_id",""))')" = "$app_id" ] &&
    printf '%s' "$stored" | token_ok "$host"; then
    log "reusing stored secret in $SM_NAME"
  else
    log "creating a new OAuth secret for $SP_NAME"
    tmp="$(umask 077 && mktemp -d)"
    databricks service-principal-secrets-proxy create "$sp_id" --profile "$DBX_PROFILE" -o json >"$tmp/secret.json"
    _APP="$app_id" _SPID="$sp_id" _NAME="$SP_NAME" _HOST="$host" python3 -I -c '
import json, os, sys
s = json.load(open(sys.argv[1]))
out = {"client_id": os.environ["_APP"], "client_secret": s["secret"], "sp_id": os.environ["_SPID"],
       "display_name": os.environ["_NAME"], "workspace_url": os.environ["_HOST"], "secret_id": s.get("id")}
json.dump(out, open(sys.argv[2], "w"))
' "$tmp/secret.json" "$tmp/sm.json"
    rm -f "$tmp/secret.json"
    if aws secretsmanager describe-secret "${AWS_ARGS[@]}" --secret-id "$SM_NAME" >/dev/null 2>&1; then
      python3 -I -c 'import json,sys; print(json.dumps({"SecretId": sys.argv[2], "SecretString": open(sys.argv[1]).read()}))' "$tmp/sm.json" "$SM_NAME" |
        aws_json secretsmanager put-secret-value >/dev/null
    else
      python3 -I -c '
import json, sys
print(json.dumps({"Name": sys.argv[2], "Description": "OAuth M2M secret of the shared Databricks SP sqllb-bench-sp",
  "SecretString": open(sys.argv[1]).read(),
  "Tags": [{"Key": "project", "Value": "sqllb-bench"}, {"Key": "owner", "Value": "alex.feng@databricks.com"},
           {"Key": "Owner", "Value": "alex.feng@databricks.com"}, {"Key": "architecture", "Value": "shared"},
           {"Key": "managed_by", "Value": "script"}]}))' "$tmp/sm.json" "$SM_NAME" |
        aws_json secretsmanager create-secret >/dev/null
    fi
    stored="$(cat "$tmp/sm.json")"
    rm -rf "$tmp"
    # A new secret can take a few seconds to become usable.
    for _ in 1 2 3 4 5 6; do printf '%s' "$stored" | token_ok "$host" && break; sleep 5; done
  fi

  env_set DATABRICKS_SP_CLIENT_ID "$app_id"
  env_set DATABRICKS_SP_CLIENT_SECRET "$(printf '%s' "$stored" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["client_secret"], end="")')"
  printf '{"sp_name":"%s","sp_id":"%s","client_id":"%s","secret_ref":"%s","workspace_url":"%s"}\n' \
    "$SP_NAME" "$sp_id" "$app_id" "$SM_NAME" "$host"
}

main "$@"
