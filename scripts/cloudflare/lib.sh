# shellcheck shell=bash
# Cloudflare API helpers for the sqllb-bench scripts. Source this file.
# Reads CLOUDFLARE_API_TOKEN / CLOUDFLARE_TUNNEL_TOKEN from the main checkout's
# .env (see scripts/lib/env.sh). Secret values never appear on any process's
# argv: jq reads them from its environment (env.VAR) and hands curl the auth
# header through a file descriptor. Nothing secret is printed.

_cf_lib_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "$_cf_lib_dir/env.sh" ]; then
  # Installed copy (<state>/tools/cloudflare, see install-tools.sh): env.sh sits
  # next to this file and finds the main checkout through its MAIN_CHECKOUT file.
  # shellcheck source=../lib/env.sh
  . "$_cf_lib_dir/env.sh"
else
  # shellcheck source=../lib/env.sh
  . "$_cf_lib_dir/../lib/env.sh"
fi
unset _cf_lib_dir

CF_API="https://api.cloudflare.com/client/v4"
: "${CF_TUNNEL_NAME:=onprem-sqlserver}"
: "${CF_MESH_NODE_NAME:=sqllb-bench-aws-relay}"
: "${CF_ONPREM_CIDR:=172.28.0.0/24}"
: "${CF_VPC_CIDR:=10.20.0.0/16}"

cf_init() {
  env_load CLOUDFLARE_API_TOKEN CLOUDFLARE_TUNNEL_TOKEN CLOUDFLARE_ACCOUNT_ID CLOUDFLARE_TUNNEL_ID
  env_require CLOUDFLARE_API_TOKEN || return 1
  # The tunnel token is base64 JSON {"a": account_id, "t": tunnel_id, "s": secret}.
  # jq reads it from the environment and prints only a and t. Its error text is
  # dropped: a parse error would quote part of the decoded token.
  if [ -z "${CLOUDFLARE_ACCOUNT_ID:-}" ] || [ -z "${CLOUDFLARE_TUNNEL_ID:-}" ]; then
    env_require CLOUDFLARE_TUNNEL_TOKEN || return 1
    local ids
    ids="$(jq -rn 'env.CLOUDFLARE_TUNNEL_TOKEN | @base64d | fromjson | "\(.a) \(.t)"' 2>/dev/null)" \
      || { echo "CLOUDFLARE_TUNNEL_TOKEN in $ENV_FILE isn't a valid tunnel token" >&2; return 1; }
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

# cf_get VAR PATH -> read-only GET. Sets VAR to the response body and VAR_http
# to the HTTP status ("000" if curl got no response). Returns 0 on HTTP 2xx with
# success == true. It assigns in the caller's shell (call it directly, not in
# $(...)), so the status survives. PATH is as for cf().
cf_get() {
  local _cfg_var="$1" _cfg_path="$2" _cfg_url _cfg_resp _cfg_code _cfg_body
  case "$_cfg_path" in
    acct:*) _cfg_url="$ACCT/${_cfg_path#acct:}" ;;
    *) _cfg_url="$CF_API$_cfg_path" ;;
  esac
  _cfg_resp="$(curl -sS -X GET "$_cfg_url" -H @<(cf_auth_header) -w $'\n%{http_code}')" || true
  _cfg_code="${_cfg_resp##*$'\n'}"
  if [ "$_cfg_code" = "$_cfg_resp" ]; then _cfg_body=""; else _cfg_body="${_cfg_resp%$'\n'*}"; fi
  [[ "$_cfg_code" =~ ^[0-9]{3}$ ]] || _cfg_code=000
  printf -v "$_cfg_var" '%s' "$_cfg_body"
  printf -v "${_cfg_var}_http" '%s' "$_cfg_code"
  [[ "$_cfg_code" == 2?? ]] && [ "$(jq -r '.success // false' <<<"$_cfg_body" 2>/dev/null)" = "true" ]
}

# cf_get_all VAR PATH -> like cf_get, but follows pagination (page/total_pages,
# page*per_page < total_count, or result_info.cursor) and returns one
# {"success": true, "result": [every item]} document. PATH should set per_page.
# On the first failing page, VAR/VAR_http hold that page's body and status.
# Pages are merged through jq's stdin, never its argv.
cf_get_all() {
  local _cga_var="$1" _cga_path="$2" _cga_sep='?' _cga_q="" _cga_acc='[]' _cga_next _cga_i
  local _cga_page _cga_page_http
  case "$_cga_path" in *\?*) _cga_sep='&' ;; esac
  for ((_cga_i = 0; _cga_i < 100; _cga_i++)); do
    if ! cf_get _cga_page "$_cga_path$_cga_q"; then
      printf -v "$_cga_var" '%s' "$_cga_page"
      printf -v "${_cga_var}_http" '%s' "$_cga_page_http"
      return 1
    fi
    _cga_acc="$(printf '%s\n%s\n' "$_cga_acc" "$_cga_page" | jq -cs '.[0] + ([.[1].result[]?])')"
    # shellcheck disable=SC2016 # jq program text
    _cga_next="$(jq -r --arg sep "$_cga_sep" '
      (.result_info // {}) as $i | ([.result[]?] | length) as $n
      | if ($i.cursor // "") != "" and ($i.per_page // 0) > 0 and $n >= $i.per_page then
          "\($sep)cursor=\($i.cursor | @uri)"
        elif ($i.page // 0) > 0 and $n > 0 and (
               (($i.total_pages // 0) > $i.page)
               or (($i.total_pages // null) == null and ($i.total_count // 0) > ($i.page * ($i.per_page // $n)))) then
          "\($sep)page=\($i.page + 1)"
        else "" end' <<<"$_cga_page")"
    [ -n "$_cga_next" ] || break
    _cga_q="$_cga_next"
  done
  printf -v "$_cga_var" '%s' "$(jq -c '{success: true, result: .}' <<<"$_cga_acc")"
  printf -v "${_cga_var}_http" '%s' 200
}

# cf_errors JSON -> one-line summary of .errors for logs (no secrets in CF errors).
cf_errors() { jq -c '[.errors[]? | {code, message}]' <<<"$1" 2>/dev/null || printf '%s\n' "$1" | head -c 300; }
