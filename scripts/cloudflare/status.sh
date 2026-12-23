#!/usr/bin/env bash
# Read-only status of the sqllb-bench Cloudflare setup.
#   scripts/cloudflare/status.sh             everything
#   scripts/cloudflare/status.sh connectors  tunnel connectors only
#   scripts/cloudflare/status.sh --json      machine-readable summary
# Prints IDs and states only (no secrets).
#
# Native-connector guard (docs/02 §8): `connectors` and the default mode exit 1
# if a native macOS cloudflared is attached to the tunnel (a darwin_* connector)
# or its launchd service is installed. Only the Docker cloudflared can reach
# 172.28.0.10; Cloudflare spreads flows across connectors, so a native one
# blackholes part of the traffic. scripts/onprem.sh up runs the same check.
# CF_NATIVE_PLISTS (space-separated paths) overrides the plist locations for tests.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib.sh
. "$HERE/lib.sh"
: "${CF_NATIVE_PLISTS:=/Library/LaunchDaemons/com.cloudflare.cloudflared.plist $HOME/Library/LaunchAgents/com.cloudflare.cloudflared.plist}"
cf_init

# connectors -> lists the tunnel's connectors; returns 1 (refuse) if a native
# macOS connector is attached or a cloudflared launchd plist is installed, or
# if the connections API can't be read (unknown state is not a pass).
connectors() {
  local r n p rc=0
  for p in $CF_NATIVE_PLISTS; do
    if [ -e "$p" ]; then
      echo "REFUSE: native cloudflared launchd service is installed: $p"
      rc=1
    fi
  done
  if ! r="$(cf GET "acct:cfd_tunnel/$CLOUDFLARE_TUNNEL_ID/connections")"; then
    echo "REFUSE: can't read tunnel connections: $(cf_errors "$r")"
    return 1
  fi
  jq -r '.result[] | "connector \(.id) arch=\(.arch) version=\(.client_version // .version // "?") started=\(.run_at) edges=\([.conns[]?.colo_name] | join(","))"' <<<"$r"
  n="$(jq '.result | length' <<<"$r")"
  echo "connectors: $n (expected 1: the Docker cloudflared, arch linux_*)"
  if jq -e '.result[] | select((.arch // "") | startswith("darwin"))' <<<"$r" >/dev/null; then
    echo "REFUSE: a native macOS connector (darwin_*) is serving this tunnel. It can't reach 172.28.0.10,"
    echo "        so the flows Cloudflare sends to it fail."
    rc=1
  fi
  if [ "$rc" != 0 ]; then
    echo "Fix: sudo cloudflared service uninstall (scripts/cloudflare/README.md, section C), then re-run this check."
  fi
  return "$rc"
}

summary_json() {
  local t routes wc pol conn dev c
  t="$(cf GET "acct:cfd_tunnel/$CLOUDFLARE_TUNNEL_ID")" || true
  c="$(cf GET "acct:cfd_tunnel/$CLOUDFLARE_TUNNEL_ID/connections")" || true
  routes="$(cf GET "acct:teamnet/routes?is_deleted=false&per_page=1000")" || true
  wc="$(cf GET "acct:warp_connector?is_deleted=false&name=$CF_MESH_NODE_NAME")" || true
  pol="$(cf GET "acct:devices/policies")" || true
  conn="$(cf GET "acct:zerotrust/connectivity_settings")" || true
  dev="$(cf GET "acct:devices/settings")" || true
  cfg="$(cf GET "acct:cfd_tunnel/$CLOUDFLARE_TUNNEL_ID/configurations")" || true
  jq -n --argjson t "$t" --argjson c "$c" --argjson routes "$routes" --argjson wc "$wc" --argjson pol "$pol" \
    --argjson conn "$conn" --argjson dev "$dev" --argjson cfg "$cfg" '{
    tunnel: {id: $t.result.id, name: $t.result.name, status: $t.result.status,
             warp_routing: ($cfg.result.config["warp-routing"].enabled // null),
             connectors: [$c.result[]? | {id, arch, run_at, edges: [.conns[]?.colo_name]}]},
    routes: [$routes.result[]? | select(.comment // "" | startswith("sqllb-bench")) | {network, tunnel_id, tunnel_name}],
    mesh_node: ([$wc.result[]? | {id, name, status}][0] // null),
    mesh_device_profile: ([$pol.result[]? | select(.name == "sqllb-bench Mesh nodes")
                           | {policy_id, match, precedence, include: [.include[]?.address]}][0] // null),
    connectivity: $conn.result, device_settings: ($dev.result | {gateway_proxy_enabled, gateway_udp_proxy_enabled, use_zt_virtual_ip})
  }'
}

case "${1:-all}" in
  connectors) connectors ;;
  --json) summary_json ;;
  all) summary_json | jq -r '
      "tunnel \(.tunnel.name) \(.tunnel.status) warp-routing=\(.tunnel.warp_routing)",
      (.routes[] | "route \(.network) -> \(.tunnel_name // .tunnel_id)"),
      "mesh node: \(.mesh_node // "none" | tostring)",
      "mesh device profile: \(.mesh_device_profile // "none" | tostring)",
      "connectivity: \(.connectivity | tostring)",
      "device settings: \(.device_settings | tostring)"'
       connectors ;;
  *) echo "usage: status.sh [connectors|--json]" >&2; exit 1 ;;
esac
