# shellcheck shell=bash
# shellcheck disable=SC2034 # REPO, RC, OUT, S_* are set here for the test files that source this
# Hermetic test harness for the sqllb-bench scripts. Source from a test file.
#
# Every test runs against a sandbox in a temp dir:
#   - ENV_FILE: a fake .env whose secrets are random sentinels (never the real .env)
#   - SQLLB_STATE_DIR: a temp state dir
#   - PATH shims: fake aws/curl/docker (they never touch AWS, Cloudflare or
#     Docker) plus logging wrappers around the real tools the scripts exec
#     (jq, mktemp, cat, ...). Every wrapped exec's argv goes to $ARGV_LOG, so a
#     test can prove no secret value ever reached a process's argv.
#   - CF_NATIVE_PLISTS points at temp paths; nothing reads or writes /Library.
# SQLLB_TEST_REPO overrides the tree under test (e.g. an old commit's files
# extracted with git archive) to show a test catches the original bug.
set -euo pipefail

REPO="${SQLLB_TEST_REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT
SHIMS="$T/shims"
export ARGV_LOG="$T/argv.log" CAPTURE="$T/capture" FAKE_RT_DIR="$T/rt"
mkdir -p "$SHIMS" "$CAPTURE" "$FAKE_RT_DIR" "$T/state/outputs"
: >"$ARGV_LOG"

rand() { python3 -I -c 'import secrets; print(secrets.token_hex(12))'; }
S_API="SENTINEL-API-$(rand)"
S_TUNNEL_SECRET="SENTINEL-TUNSEC-$(rand)"
S_MESH="SENTINEL-MESH-$(rand)"
S_SA="SENTINEL-SA-$(rand)"
S_READER="SENTINEL-READER-$(rand)"
S_WRITER="SENTINEL-WRITER-$(rand)"
S_TUNNEL_TOKEN="$(printf '{"a":"acct-test","t":"tun-test","s":"%s"}' "$S_TUNNEL_SECRET" | base64 | tr -d '\n')"
printf '%s\n' "$S_API" "$S_TUNNEL_SECRET" "$S_MESH" "$S_SA" "$S_READER" "$S_WRITER" "$S_TUNNEL_TOKEN" >"$T/sentinels"

export ENV_FILE="$T/env" SQLLB_STATE_DIR="$T/state" CF_NATIVE_PLISTS="$T/plists/launchdaemon.plist $T/plists/launchagent.plist"
(umask 077 && cat >"$ENV_FILE" <<EOF
CLOUDFLARE_API_TOKEN=$S_API
CLOUDFLARE_TUNNEL_TOKEN=$S_TUNNEL_TOKEN
CLOUDFLARE_MESH_NODE_TOKEN=$S_MESH
MSSQL_SA_PASSWORD=$S_SA
MSSQL_BENCH_READER_PASSWORD=$S_READER
MSSQL_BENCH_WRITER_PASSWORD=$S_WRITER
EOF
)

# ------------------------------------------------ logging wrappers (real) ---
for c in jq python3 mktemp cat rm base64 sed awk grep head tail tr cut date dirname basename \
         seq sort paste wc mkdir chmod git ps tee env sleep find xargs; do
  real="$(command -v "$c" || true)"
  [ -n "$real" ] || continue
  cat >"$SHIMS/$c" <<EOF
#!/bin/bash
{ printf '%s' "$c"; for a in "\$@"; do printf ' %s' "\$a"; done; printf '\n'; } >>"\$ARGV_LOG"
exec "$real" "\$@"
EOF
  chmod +x "$SHIMS/$c"
done

# ------------------------------------------------------------- fake aws ---
cat >"$SHIMS/aws" <<'EOF'
#!/bin/bash
{ printf 'aws'; for a in "$@"; do printf ' %s' "$a"; done; printf '\n'; } >>"$ARGV_LOG"
argval() { local want="$1"; shift; while [ $# -gt 0 ]; do [ "$1" = "$want" ] && { printf '%s' "$2"; return; }; shift; done; }
f="$(argval --cli-input-json "$@")"
if [ -n "$f" ]; then
  f="${f#file://}"
  { cat "$f"; printf '\n'; } >>"$CAPTURE/aws-input.json"   # what the CLI received, via the file
  printf '%s\n' "$f" >>"$CAPTURE/aws-input-paths"
fi
case "$*" in
  *"secretsmanager describe-secret"*) exit "${FAKE_DESCRIBE_RC:-0}" ;;
  *"secretsmanager put-secret-value"*|*"secretsmanager create-secret"*) echo '{}' ;;
  *"ssm put-parameter"*) echo '{"Version": 1}' ;;
  *"ssm add-tags-to-resource"*) : ;;
  *"ec2 describe-vpc-peering-connections"*) echo "${FAKE_PCX_STATUS:-active}" ;;
  *"ec2 describe-route-tables"*) cat "$FAKE_RT_DIR/$(argval --route-table-ids "$@").json" ;;
  *"ec2 create-route"*|*"ec2 replace-route"*)
    op="$2"; rt="$(argval --route-table-id "$@")"; cidr="$(argval --destination-cidr-block "$@")"
    pcx="$(argval --vpc-peering-connection-id "$@")"
    echo "$op $rt $cidr $pcx" >>"$CAPTURE/route-mutations"
    jq --arg c "$cidr" --arg p "$pcx" '.RouteTables[0].Routes |= ([.[] | select(.DestinationCidrBlock != $c)]
        + [{DestinationCidrBlock: $c, VpcPeeringConnectionId: $p, State: "active"}])' \
      "$FAKE_RT_DIR/$rt.json" >"$FAKE_RT_DIR/$rt.json.new" && mv "$FAKE_RT_DIR/$rt.json.new" "$FAKE_RT_DIR/$rt.json"
    echo '{"Return": true}' ;;
  *) echo "fake aws: unhandled: $*" >&2; exit 64 ;;
esac
EOF

# ------------------------------------------------------------ fake curl ---
# GET responses come from, in order:
#   1. $FAKE_CONNECTIONS for the tunnel's /connections (when set)
#   2. $FAKE_CF_DIR/<name>.json (+ optional <name>.http status, default 200), where
#      <name> is the API path without /client/v4, /accounts/acct-test/ and the
#      query string, with "/" -> "__" (e.g. devices__registrations, zones)
#   3. the inline defaults below
# Non-GET requests are recorded in $CAPTURE/cf-writes ("METHOD path") and get a
# generic success. With -w (cf_get), the HTTP status follows the body after a
# newline, like `curl -w '\n%{http_code}'`.
cat >"$SHIMS/curl" <<'EOF'
#!/bin/bash
{ printf 'curl'; for a in "$@"; do printf ' %s' "$a"; done; printf '\n'; } >>"$ARGV_LOG"
url=""; prev=""; method=GET; wfmt=0
for a in "$@"; do
  case "$a" in https://*) url="$a" ;; esac
  if [ "$prev" = "-H" ] && [ "${a#@}" != "$a" ]; then cat "${a#@}" >>"$CAPTURE/curl-headers"; fi
  [ "$prev" = "-X" ] && method="$a"
  [ "$prev" = "-w" ] && wfmt=1
  prev="$a"
done
[ "$prev" = "@-" ] && cat >/dev/null   # drain a --data-binary @- body
path="${url#https://api.cloudflare.com/client/v4}"; path="${path%%\?*}"
name="${path#/accounts/acct-test}"; name="${name#/}"; name="${name//\//__}"
q=""; case "$url" in *\?*) q="${url#*\?}" ;; esac
tag=""   # later pages: <name>.page2.json, <name>.cursor-<c>.json
case "&$q&" in *"&page="*) p="${q##*page=}"; p="${p%%&*}"; [ "$p" = 1 ] || tag=".page$p" ;; esac
case "&$q&" in *"&cursor="*) c="${q##*cursor=}"; c="${c%%&*}"; tag=".cursor-$c" ;; esac
fixture=""
if [ -n "${FAKE_CF_DIR:-}" ]; then
  if [ -n "$tag" ] && [ -f "$FAKE_CF_DIR/$name$tag.json" ]; then fixture="$FAKE_CF_DIR/$name$tag"
  elif [ -f "$FAKE_CF_DIR/$name.json" ]; then fixture="$FAKE_CF_DIR/$name"; fi
fi
code=200
if [ "$method" != GET ]; then
  echo "$method $path" >>"$CAPTURE/cf-writes"
  body='{"success":true,"result":{"id":"created-by-test"}}'
elif [ -n "${FAKE_CONNECTIONS:-}" ] && [[ "$path" == */cfd_tunnel/*/connections ]]; then
  body="$(cat "$FAKE_CONNECTIONS")"
elif [ -n "$fixture" ]; then
  body="$(cat "$fixture.json")"
  [ -f "$fixture.http" ] && code="$(cat "$fixture.http")"
else
  case "$url" in
    */cfd_tunnel/tun-test) body='{"success":true,"result":{"id":"tun-test","name":"onprem-sqlserver","status":"healthy"}}' ;;
    */configurations) body='{"success":true,"result":{"config":{"warp-routing":{"enabled":true}}}}' ;;
    */connectivity_settings|*/devices/settings) body='{"success":true,"result":{}}' ;;
    *) body='{"success":true,"result":[]}' ;;
  esac
fi
printf '%s\n' "$body"
[ "$wfmt" = 1 ] && printf '%s' "$code"
exit 0
EOF

# ---------------------------------------------------------- fake docker ---
cat >"$SHIMS/docker" <<'EOF'
#!/bin/bash
{ printf 'docker'; for a in "$@"; do printf ' %s' "$a"; done; printf '\n'; } >>"$ARGV_LOG"
touch "$CAPTURE/DOCKER_CALLED"
echo "fake docker: refusing to run in tests" >&2
exit 99
EOF
chmod +x "$SHIMS/aws" "$SHIMS/curl" "$SHIMS/docker"

# ------------------------------------- Cloudflare fixtures (live-shaped) ---
# Default GET responses, shaped like the live account on 2026-12-23 (IDs and
# names replaced): Zero Trust Free, 0 seats, 1 tunnel with 1 linux_arm64
# connector, 1 healthy Mesh node with its one registration, the 2 sqllb-bench
# routes, the default + Mesh device profiles, every tripwire empty, HTTP 403 on
# subscriptions and Logpush. Tests change them with cf_fixture; cf_reset restores.
CF_DEFAULT="$T/cf-default"
export FAKE_CF_DIR="$T/cf"
mkdir -p "$CF_DEFAULT"
fx() { cat >"$CF_DEFAULT/$1.json"; [ -z "${2:-}" ] || printf '%s\n' "$2" >"$CF_DEFAULT/$1.http"; }
DENIED='{"success":false,"errors":[{"code":10000,"message":"Authentication error"}],"messages":[],"result":null}'
fx subscriptions 403 <<<"$DENIED"
fx logpush__jobs 403 <<<"$DENIED"
fx access__users <<<'{"result":[],"success":true,"errors":[],"messages":[],"result_info":{"page":1,"per_page":100,"count":0,"total_count":0,"total_pages":0}}'
fx cfd_tunnel <<'EOF'
{"success":true,"errors":[],"messages":[],"result":[{"id":"tun-test","account_tag":"acct-test","created_at":"2026-12-23T01:10:41Z","deleted_at":null,
 "name":"onprem-sqlserver","connections":[{"colo_name":"syd01","id":"edge-1","is_pending_reconnect":false,"client_id":"conn-0","client_version":"2026.12.2"}],
 "conns_active_at":"2026-12-23T01:14:59Z","conns_inactive_at":null,"tun_type":"cfd_tunnel","metadata":{},"status":"healthy","remote_config":true,"config_src":"cloudflare"}],
 "result_info":{"page":1,"per_page":100,"count":1,"total_count":1}}
EOF
fx cfd_tunnel__tun-test__connections <<'EOF'
{"success":true,"errors":[],"messages":[],"result":[{"id":"conn-0","features":[],"version":"2026.12.2","arch":"linux_arm64",
 "conns":[{"colo_name":"syd01","id":"edge-1","is_pending_reconnect":false,"opened_at":"2026-12-23T03:05:16Z","client_id":"conn-0","client_version":"2026.12.2"},
          {"colo_name":"syd08","id":"edge-2","is_pending_reconnect":false,"opened_at":"2026-12-23T03:05:16Z","client_id":"conn-0","client_version":"2026.12.2"}],
 "run_at":"2026-12-23T03:05:16Z","ha_status":null}]}
EOF
fx warp_connector <<'EOF'
{"success":true,"errors":[],"messages":[],"result":[{"id":"mesh-test","account_tag":"acct-test","created_at":"2026-12-23T03:34:09Z","deleted_at":null,
 "name":"sqllb-bench-aws-relay","connections":[{"colo_name":"pdx02","id":"edge-9","is_pending_reconnect":false,"client_id":"dev-relay","client_version":"n/a"}],
 "conns_active_at":"2026-12-23T03:34:44Z","conns_inactive_at":null,"tun_type":"warp_connector","metadata":{},"status":"healthy"}],
 "result_info":{"page":1,"per_page":100,"count":1,"total_count":1}}
EOF
fx warp_connector__mesh-test__connections <<'EOF'
{"success":true,"errors":[],"messages":[],"result":[{"id":"dev-relay","features":[""],"version":"no_version","arch":"no_arch",
 "conns":[{"colo_name":"pdx02","id":"edge-9","opened_at":"2026-12-23T03:34:44Z","client_id":"dev-relay","client_version":"no_version"}],
 "run_at":"2026-12-23T03:34:44Z","ha_status":"active"}]}
EOF
fx warp_connector__mesh-test__token <<<"{\"success\":true,\"errors\":[],\"messages\":[],\"result\":\"$S_MESH\"}"
fx teamnet__routes <<'EOF'
{"success":true,"errors":[],"messages":[],"result":[
 {"id":"route-vpc","tun_type":"warp_connector","network":"10.20.0.0/16","tunnel_id":"mesh-test","comment":"sqllb-bench: AWS benchmark VPC behind Mesh relay",
  "created_at":"2026-12-23T03:34:10Z","deleted_at":null,"virtual_network_id":"vnet-test","tunnel_name":"sqllb-bench-aws-relay","virtual_network_name":"default"},
 {"id":"route-onprem","tun_type":"cfd_tunnel","network":"172.28.0.0/24","tunnel_id":"tun-test","comment":"sqllb-bench: Mac Docker network (SQL Server 172.28.0.10)",
  "created_at":"2026-12-23T01:20:00Z","deleted_at":null,"virtual_network_id":"vnet-test","tunnel_name":"onprem-sqlserver","virtual_network_name":"default"}],
 "result_info":{"page":1,"per_page":100,"count":2,"total_count":2}}
EOF
fx teamnet__virtual_networks <<<'{"success":true,"errors":[],"messages":[],"result":[{"id":"vnet-test","name":"default","is_default_network":true}]}'
fx zerotrust__routes__hostname <<<'{"success":true,"errors":[],"messages":[],"result":[],"result_info":{"page":1,"per_page":100,"count":0,"total_count":0}}'
fx devices__registrations <<'EOF'
{"success":true,"errors":[],"result_info":{"count":1,"cursor":"c-end","per_page":100},"result":[
 {"created_at":"2026-12-23T03:34:43Z","device":{"client_version":"2026.9.3927","id":"dev-relay","name":"ip-10-20-1-10"},"id":"dev-relay",
  "key":"FAKE-DEVICE-PUBLIC-KEY","key_type":"secp256r1","last_seen_at":"2026-12-23T11:22:25Z","registration_type":"warp","tunnel_type":"masque",
  "updated_at":"2026-12-23T03:34:44Z","user":{"email":"warp_connector@test-team.cloudflareaccess.com","id":"user-mesh","name":""},
  "virtual_ipv4":"100.96.0.1","virtual_ipv6":"2606:4700:cf1:1000::1"}]}
EOF
fx devices__policies <<'EOF'
{"success":true,"errors":[],"messages":[],"result":[
 {"policy_id":"profile-mesh","name":"sqllb-bench Mesh nodes","default":false,"enabled":true,
  "match":"identity.email == \"warp_connector@test-team.cloudflareaccess.com\"","precedence":100},
 {"policy_id":"profile-default","default":true,"enabled":true}],
 "result_info":{"page":1,"per_page":2,"count":2,"total_count":2}}
EOF
fx zones <<<'{"result":[],"result_info":{"page":1,"per_page":50,"total_pages":0,"count":0,"total_count":0},"success":true,"errors":[],"messages":[]}'
fx gateway__proxy_endpoints <<<'{"result":[],"success":true,"errors":[],"messages":[]}'
fx infrastructure__targets <<<'{"result":[],"success":true,"errors":[],"messages":[],"result_info":{"page":1,"per_page":50,"count":0,"total_count":0}}'
fx access__apps <<<'{"result":[],"success":true,"errors":[],"messages":[],"result_info":{"page":1,"per_page":50,"count":0,"total_count":0,"total_pages":0}}'
fx dex__devices__dex_tests <<<'{"result":{"dex_tests":[]},"success":true,"errors":[],"messages":[],"result_info":{"page":1,"per_page":50,"count":0,"total_count":0,"total_pages":0}}'
fx gateway__rules <<'EOF'
{"result":[{"id":"rule-1","name":"Do Not Inspect","precedence":0,"enabled":true,"action":"off","filters":["http"],"deleted_at":null},
           {"id":"rule-2","name":"Default deny for private traffic","precedence":10000,"enabled":false,"action":"block","filters":["l4"],"deleted_at":null}],
 "success":true,"errors":[],"messages":[]}
EOF
fx gateway__configuration <<<'{"result":{"settings":{"antivirus":null,"tls_decrypt":{"enabled":false},"activity_log":null,"block_page":null,"fips":null}},"success":true,"errors":[],"messages":[]}'
fx access__organizations <<<'{"success":true,"errors":[],"messages":[],"result":{"auth_domain":"test-team.cloudflareaccess.com","name":"test-team"}}'
unset -f fx

cf_reset() { rm -rf "$FAKE_CF_DIR"; cp -R "$CF_DEFAULT" "$FAKE_CF_DIR"; : >"$CAPTURE/cf-writes"; }
cf_fixture() { # NAME [HTTP] < JSON -> serve JSON (with that HTTP status, default 200) for GET NAME
  cat >"$FAKE_CF_DIR/$1.json"
  if [ -n "${2:-}" ]; then printf '%s\n' "$2" >"$FAKE_CF_DIR/$1.http"; else rm -f "$FAKE_CF_DIR/$1.http"; fi
}
cf_edit() { # NAME JQ_FILTER -> rewrite a served fixture in place
  jq "$2" "$FAKE_CF_DIR/$1.json" >"$FAKE_CF_DIR/$1.json.new" && mv "$FAKE_CF_DIR/$1.json.new" "$FAKE_CF_DIR/$1.json"
}
cf_reset

# -------------------------------------------------------------- helpers ---
connections_json() { # arch... -> writes a fake connections response, prints its path
  local f="$T/connections.$RANDOM.json"
  printf '%s\n' "$@" | jq -R . | jq -s '{success: true, result: [to_entries[]
    | {id: "conn-\(.key)", arch: .value, client_version: "2026.12.2", run_at: "2026-12-23T00:00:00Z", conns: [{colo_name: "syd01"}]}]}' >"$f"
  printf '%s' "$f"
}

# run CMD... -> sets OUT (stdout+stderr) and RC; CMD runs with the shims first on PATH.
run() {
  set +e
  OUT="$(PATH="$SHIMS:$PATH" "$@" 2>&1)"
  RC=$?
  set -e
}

# run_split CMD... -> like run, but OUT is stdout only and ERR is stderr.
run_split() {
  set +e
  OUT="$(PATH="$SHIMS:$PATH" "$@" 2>"$T/stderr")"
  RC=$?
  ERR="$(cat "$T/stderr")"
  set -e
}

PASS=0; FAIL=0
ok()   { printf '  ok    %s\n' "$1"; PASS=$((PASS + 1)); }
bad()  { printf '  FAIL  %s\n' "$1"; [ -n "${2:-}" ] && printf '%s\n' "$2" | sed 's/^/        | /'; FAIL=$((FAIL + 1)); }
expect() { # name condition-command...
  local name="$1"; shift
  if "$@"; then ok "$name"; else bad "$name" "${OUT:-}"; fi
}
has()     { grep -qF -- "$1" <<<"$OUT"; }
argv_clean() { ! grep -qF -f "$T/sentinels" "$ARGV_LOG"; }
argv_hits()  { grep -oF -f "$T/sentinels" "$ARGV_LOG" | sed 's/\(SENTINEL-[A-Z]*\)-.*/\1-.../' | sort | uniq -c | tr '\n' ' '; }
docker_not_called() { [ ! -e "$CAPTURE/DOCKER_CALLED" ]; }
expect_argv_clean() { # name -> ok if no sentinel is in $ARGV_LOG, else FAIL with hit counts
  if argv_clean; then ok "$1"; else bad "$1" "secret sentinels found on argv: $(argv_hits)"; fi
}
finish() {
  printf '%s: %d passed, %d failed\n' "$(basename "$0")" "$PASS" "$FAIL"
  [ "$FAIL" = 0 ]
}
