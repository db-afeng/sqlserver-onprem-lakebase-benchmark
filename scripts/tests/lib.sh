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
cat >"$SHIMS/curl" <<'EOF'
#!/bin/bash
{ printf 'curl'; for a in "$@"; do printf ' %s' "$a"; done; printf '\n'; } >>"$ARGV_LOG"
url=""; prev=""
for a in "$@"; do
  case "$a" in https://*) url="$a" ;; esac
  if [ "$prev" = "-H" ] && [ "${a#@}" != "$a" ]; then cat "${a#@}" >>"$CAPTURE/curl-headers"; fi
  prev="$a"
done
[ "$prev" = "@-" ] && cat >/dev/null   # drain a --data-binary @- body
case "$url" in
  */connections) cat "${FAKE_CONNECTIONS:?}" ;;
  */cfd_tunnel/tun-test) echo '{"success":true,"result":{"id":"tun-test","name":"onprem-sqlserver","status":"healthy"}}' ;;
  */configurations) echo '{"success":true,"result":{"config":{"warp-routing":{"enabled":true}}}}' ;;
  */connectivity_settings|*/devices/settings) echo '{"success":true,"result":{}}' ;;
  *) echo '{"success":true,"result":[]}' ;;
esac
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
