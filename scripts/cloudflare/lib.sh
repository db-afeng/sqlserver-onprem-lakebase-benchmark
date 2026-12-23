# shellcheck shell=bash
# Cloudflare API helpers for the sqllb-bench scripts. Source this file.
# Reads CLOUDFLARE_API_TOKEN / CLOUDFLARE_TUNNEL_TOKEN from the main checkout's
# .env (see scripts/lib/env.sh). Secret values never appear on any process's
# argv: jq reads them from its environment (env.VAR) and hands curl the auth
# header through a file descriptor. Nothing secret is printed.

# shellcheck source=../lib/env.sh
. "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib/env.sh"

CF_API="https://api.cloudflare.com/client/v4"
: "${CF_TUNNEL_NAME:=onprem-sqlserver}"
: "${CF_MESH_NODE_NAME:=sqllb-bench-aws-relay}"
: "${CF_ONPREM_CIDR:=172.28.0.0/24}"
: "${CF_VPC_CIDR:=10.20.0.0/16}"

cf_init() {
  env_load CLOUDFLARE_API_TOKEN CLOUDFLARE_TUNNEL_TOKEN CLOUDFLARE_ACCOUNT_ID CLOUDFLARE_TUNNEL_ID
  env_require CLOUDFLARE_API_TOKEN || return 1
  # The tunnel token is base64 JSON {"a": account_id, "t": tunnel_id, "s": secret}.
  # jq reads it from the environment and prints only a and t.
  if [ -z "${CLOUDFLARE_ACCOUNT_ID:-}" ] || [ -z "${CLOUDFLARE_TUNNEL_ID:-}" ]; then
    env_require CLOUDFLARE_TUNNEL_TOKEN || return 1
    local ids
    ids="$(jq -rn 'env.CLOUDFLARE_TUNNEL_TOKEN | @base64d | fromjson | "\(.a) \(.t)"')"
    [ -n "${CLOUDFLARE_ACCOUNT_ID:-}" ] || CLOUDFLARE_ACCOUNT_ID="${ids%% *}"
    [ -n "${CLOUDFLARE_TUNNEL_ID:-}" ] || CLOUDFLARE_TUNNEL_ID="${ids##* }"
  fi
  export CLOUDFLARE_ACCOUNT_ID CLOUDFLARE_TUNNEL_ID
  ACCT="$CF_API/accounts/$CLOUDFLARE_ACCOUNT_ID"
}

# cf_auth_header -> "Authorization: Bearer <token>" on stdout. jq reads the token
# from its environment, so only the program text is on jq's argv. Used as
# `curl -H @<(cf_auth_header)`.
cf_auth_header() { jq -rn '"Authorization: Bearer \(env.CLOUDFLARE_API_TOKEN)"'; }

# cf METHOD PATH [JSON_BODY] -> prints the JSON response; returns non-zero if success != true.
# PATH may be absolute (/accounts/...) or relative to the account (starting with "acct:").
cf() {
  local method="$1" path="$2" body="${3:-}" url resp
  case "$path" in
    acct:*) url="$ACCT/${path#acct:}" ;;
    *) url="$CF_API$path" ;;
  esac
  if [ -n "$body" ]; then
    resp="$(curl -sS -X "$method" "$url" \
      -H @<(cf_auth_header) \
      -H 'Content-Type: application/json' --data-binary @- <<<"$body")"
  else
    resp="$(curl -sS -X "$method" "$url" \
      -H @<(cf_auth_header))"
  fi
  printf '%s\n' "$resp"
  [ "$(jq -r '.success // false' <<<"$resp" 2>/dev/null)" = "true" ]
}

# cf_errors JSON -> one-line summary of .errors for logs (no secrets in CF errors).
cf_errors() { jq -c '[.errors[]? | {code, message}]' <<<"$1" 2>/dev/null || printf '%s\n' "$1" | head -c 300; }
