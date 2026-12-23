#!/usr/bin/env bash
# Idempotent Cloudflare Zero Trust setup for the sqllb-bench network path
# (docs/01 §1). Free plan only. Safe to re-run; each step checks current state.
#
#   0. Free-plan guard: status.sh plan --bootstrap (read-only). Refuses before
#      any write if the account fails it.
#   1. Tunnel onprem-sqlserver: warp-routing on (private network proxying)
#   2. Route 172.28.0.0/24 -> tunnel onprem-sqlserver
#   3. Mesh node (formerly WARP Connector) for the AWS relay; token -> .env
#      (CLOUDFLARE_MESH_NODE_TOKEN) -> SSM via scripts/put-mesh-token.sh
#   4. Route 10.20.0.0/16 -> Mesh node (return path to VPC hosts)
#   5. Dedicated include-mode device profile matching only Mesh nodes:
#      100.96.0.0/12 + 172.28.0.0/24 through Cloudflare. The default profile
#      (exclude mode, contains 172.16.0.0/12) is left untouched.
#   6. Account settings Mesh needs: WARP-to-WARP (offramp_warp_enabled),
#      Gateway TCP/UDP proxy, unique device IPs.
#
# Reads CLOUDFLARE_API_TOKEN and CLOUDFLARE_TUNNEL_TOKEN from the main
# checkout's .env (scripts/lib/env.sh). Prints IDs and status only.
# Flags: --skip-ssm  don't push the Mesh token to SSM.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib.sh
. "$HERE/lib.sh"

SKIP_SSM=0
[ "${1:-}" = "--skip-ssm" ] && SKIP_SSM=1

cf_init
echo "account=$CLOUDFLARE_ACCOUNT_ID tunnel=$CLOUDFLARE_TUNNEL_ID"

# ------------------------------------------------------- Free-plan guard ---
# Read-only, before the first write (README "Staying on the Free plan"). In
# --bootstrap mode, any resource this script creates that doesn't exist yet
# (Mesh node, either route, the Mesh device profile) may be missing, and nothing
# needs to be running yet. Everything else is strict: subscriptions, seats,
# extra tunnels/nodes/routes/profiles, non-Mesh devices, paid features. Once
# all of them exist (an existing account), every check is strict, so any
# violation stops this script before it writes anything.
echo "[0] Free-plan guard (status.sh plan --bootstrap, read-only)"
if ! "$HERE/status.sh" plan --bootstrap; then
  echo "REFUSING to change the Cloudflare account: it failed the Free-plan check above." >&2
  echo "Fix each FAIL (scripts/cloudflare/README.md, \"Staying on the Free plan\"), then re-run setup.sh." >&2
  exit 1
fi

FAILED=()
fail() { # step-name response
  FAILED+=("$1")
  echo "  FAILED $1: $(cf_errors "$2")" >&2
}

# ------------------------------------------------------------ prerequisites ---
r="$(cf GET "acct:cfd_tunnel/$CLOUDFLARE_TUNNEL_ID")" || { echo "cannot read tunnel: $(cf_errors "$r")" >&2; exit 1; }
tname="$(jq -r '.result.name' <<<"$r")"
[ "$tname" = "$CF_TUNNEL_NAME" ] || { echo "tunnel token is for '$tname', expected '$CF_TUNNEL_NAME'" >&2; exit 1; }

r="$(cf GET "acct:teamnet/virtual_networks?is_default_network=true&is_deleted=false")" || { echo "cannot read vnets: $(cf_errors "$r")" >&2; exit 1; }
VNET_ID="$(jq -r '.result[0].id' <<<"$r")"
echo "default virtual network: $VNET_ID"

r="$(cf GET "acct:access/organizations")" || { echo "cannot read Zero Trust org: $(cf_errors "$r")" >&2; exit 1; }
AUTH_DOMAIN="$(jq -r '.result.auth_domain' <<<"$r")"
TEAM="${AUTH_DOMAIN%%.cloudflareaccess.com}"
MESH_IDENTITY="warp_connector@${TEAM}.cloudflareaccess.com"
echo "team: $TEAM"

# ------------------------------------------- 1. warp-routing on the tunnel ---
echo "[1] tunnel warp-routing"
r="$(cf GET "acct:cfd_tunnel/$CLOUDFLARE_TUNNEL_ID/configurations")" || true
if [ "$(jq -r '.result.config["warp-routing"].enabled // false' <<<"$r")" = "true" ]; then
  echo "  already enabled"
else
  body="$(jq -c '(.result.config // {}) as $c
    | {config: ($c + {"warp-routing": {enabled: true}}
        + (if (($c.ingress // []) | length) == 0 then {ingress: [{service: "http_status:404"}]} else {} end))}' <<<"$r")"
  if r="$(cf PUT "acct:cfd_tunnel/$CLOUDFLARE_TUNNEL_ID/configurations" "$body")"; then
    echo "  enabled (config version $(jq -r '.result.version' <<<"$r"))"
  else
    fail "tunnel-warp-routing" "$r"
  fi
fi

# ensure_route NETWORK TUNNEL_ID COMMENT
ensure_route() {
  local net="$1" tid="$2" comment="$3" r existing rid cur
  r="$(cf GET "acct:teamnet/routes?is_deleted=false&per_page=1000")" || { fail "route $net" "$r"; return; }
  existing="$(jq -c --arg n "$net" --arg v "$VNET_ID" '[.result[] | select(.network == $n and .virtual_network_id == $v)][0] // empty' <<<"$r")"
  if [ -n "$existing" ]; then
    rid="$(jq -r '.id' <<<"$existing")"; cur="$(jq -r '.tunnel_id' <<<"$existing")"
    if [ "$cur" = "$tid" ]; then
      echo "  route $net -> $tid exists ($rid)"
      return
    fi
    if r="$(cf PATCH "acct:teamnet/routes/$rid" "$(jq -nc --arg t "$tid" --arg c "$comment" '{tunnel_id: $t, comment: $c}')")"; then
      echo "  route $net re-pointed $cur -> $tid"
    else
      fail "route $net" "$r"
    fi
    return
  fi
  if r="$(cf POST "acct:teamnet/routes" "$(jq -nc --arg n "$net" --arg t "$tid" --arg c "$comment" --arg v "$VNET_ID" \
      '{network: $n, tunnel_id: $t, comment: $c, virtual_network_id: $v}')")"; then
    echo "  route $net -> $tid created ($(jq -r '.result.id' <<<"$r"))"
  else
    fail "route $net" "$r"
  fi
}

# ------------------------------------------------- 2. on-prem subnet route ---
echo "[2] route $CF_ONPREM_CIDR -> tunnel $CF_TUNNEL_NAME"
ensure_route "$CF_ONPREM_CIDR" "$CLOUDFLARE_TUNNEL_ID" "sqllb-bench: Mac Docker network (SQL Server 172.28.0.10)"

# ------------------------------------------------------------- 3. Mesh node ---
echo "[3] Mesh node $CF_MESH_NODE_NAME"
MESH_ID=""
if r="$(cf GET "acct:warp_connector?name=$CF_MESH_NODE_NAME&is_deleted=false")"; then
  MESH_ID="$(jq -r '.result[0].id // empty' <<<"$r")"
  if [ -n "$MESH_ID" ]; then
    echo "  exists ($MESH_ID, status $(jq -r '.result[0].status' <<<"$r"))"
  elif r="$(cf POST "acct:warp_connector" "$(jq -nc --arg n "$CF_MESH_NODE_NAME" '{name: $n}')")"; then
    MESH_ID="$(jq -r '.result.id' <<<"$r")"
    echo "  created ($MESH_ID)"
  else
    fail "mesh-node-create" "$r"
  fi
else
  fail "mesh-node-list" "$r"
fi

if [ -n "$MESH_ID" ]; then
  if r="$(cf GET "acct:warp_connector/$MESH_ID/token")"; then
    new_token="$(jq -r '.result' <<<"$r")"
    old_token="$(env_get CLOUDFLARE_MESH_NODE_TOKEN || true)"
    if [ "$new_token" != "$old_token" ]; then
      env_set CLOUDFLARE_MESH_NODE_TOKEN "$new_token"
    else
      echo "  token in .env is current"
    fi
    unset new_token old_token
    if [ "$SKIP_SSM" = 0 ]; then
      "$SQLLB_REPO_ROOT/scripts/put-mesh-token.sh"
    fi
  else
    fail "mesh-node-token" "$r"
  fi

  # --------------------------------------------- 4. VPC route -> Mesh node ---
  echo "[4] route $CF_VPC_CIDR -> Mesh node"
  ensure_route "$CF_VPC_CIDR" "$MESH_ID" "sqllb-bench: AWS benchmark VPC behind Mesh relay"
fi

# ---------------------------------------------- 5. Mesh-node device profile ---
echo "[5] device profile for Mesh nodes (match $MESH_IDENTITY)"
PROFILE_NAME="sqllb-bench Mesh nodes"
profile_body="$(jq -nc --arg name "$PROFILE_NAME" --arg id "$MESH_IDENTITY" '{
  name: $name,
  description: "sqllb-bench: Mesh nodes only. Include mode: Mesh IPs + on-prem Docker network through Cloudflare.",
  match: ("identity.email == \"" + $id + "\""),
  precedence: 100,
  enabled: true,
  service_mode_v2: {mode: "warp"},
  tunnel_protocol: "masque"
}')"
include_body="$(jq -nc --arg onprem "$CF_ONPREM_CIDR" '[
  {address: "100.96.0.0/12", description: "Cloudflare Mesh IPs"},
  {address: $onprem, description: "sqllb-bench on-prem Docker network (tunnel onprem-sqlserver)"}
]')"
if r="$(cf GET "acct:devices/policies")"; then
  PID="$(jq -r --arg n "$PROFILE_NAME" '[.result[] | select(.name == $n)][0].policy_id // empty' <<<"$r")"
  if [ -z "$PID" ]; then
    if r="$(cf POST "acct:devices/policy" "$(jq -c --argjson inc "$include_body" '. + {include: $inc}' <<<"$profile_body")")"; then
      PID="$(jq -r '.result.policy_id' <<<"$r")"
      echo "  created ($PID)"
    else
      fail "device-profile" "$r"
    fi
  else
    if r="$(cf PATCH "acct:devices/policy/$PID" "$profile_body")"; then
      echo "  updated settings ($PID)"
    else
      fail "device-profile" "$r"
    fi
    if r="$(cf PUT "acct:devices/policy/$PID/include" "$include_body")"; then
      echo "  include list set"
    else
      fail "device-profile-include" "$r"
    fi
  fi
else
  fail "device-profile-list" "$r"
fi

# -------------------------------------------------- 6. account settings ---
echo "[6] account settings"
if r="$(cf GET "acct:zerotrust/connectivity_settings")" && [ "$(jq -r '.result.offramp_warp_enabled' <<<"$r")" = "true" ]; then
  echo "  WARP-to-WARP already on"
elif r="$(cf PATCH "acct:zerotrust/connectivity_settings" '{"offramp_warp_enabled":true}')"; then
  echo "  WARP-to-WARP enabled"
else
  fail "warp-to-warp" "$r"
fi
if r="$(cf GET "acct:devices/settings")" \
  && [ "$(jq -r '[.result.gateway_proxy_enabled, .result.gateway_udp_proxy_enabled, .result.use_zt_virtual_ip] | all' <<<"$r")" = "true" ]; then
  echo "  Gateway TCP/UDP proxy and unique device IPs already on"
elif r="$(cf PATCH "acct:devices/settings" '{"gateway_proxy_enabled":true,"gateway_udp_proxy_enabled":true,"use_zt_virtual_ip":true}')"; then
  echo "  Gateway TCP/UDP proxy and unique device IPs enabled"
else
  fail "device-settings" "$r"
fi

echo
if [ "${#FAILED[@]}" -eq 0 ]; then
  echo "cloudflare setup: all steps ok"
else
  echo "cloudflare setup: ${#FAILED[@]} step(s) failed: ${FAILED[*]}" >&2
  echo "Dashboard fallback (one.dash.cloudflare.com): see scripts/cloudflare/README.md" >&2
  exit 2
fi
