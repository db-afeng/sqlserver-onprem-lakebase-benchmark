#!/usr/bin/env bash
# Read-only status of the sqllb-bench Cloudflare setup. Every API call is a GET.
#   scripts/cloudflare/status.sh                          everything
#   scripts/cloudflare/status.sh connectors [--pre-start]  tunnel connectors only
#   scripts/cloudflare/status.sh plan [--json] [--require-billing] [--pre-start|--bootstrap]
#                                                         Free-plan guard (below)
#   scripts/cloudflare/status.sh --json                   machine-readable summary
# Prints IDs and states only (no secrets).
#
# Native-connector guard (docs/02 §8): `connectors` and the default mode exit 1
# unless exactly one connector serves the tunnel and it is linux_* (the Docker
# cloudflared). They also exit 1 if a native macOS cloudflared is attached (a
# darwin_* connector) or its launchd service is installed. Only the Docker
# cloudflared can reach 172.28.0.10; Cloudflare spreads flows across
# connectors, so any other one blackholes part of the traffic. --pre-start
# (scripts/onprem.sh preflight) also accepts no connector, because the
# container may not be running yet.
# CF_NATIVE_PLISTS (space-separated paths) overrides the plist locations for tests.
#
# Free-plan guard (`plan`; scripts/cloudflare/README.md, "Staying on the Free
# plan"): the account must still be on Cloudflare Zero Trust Free and hold only
# the sqllb-bench resources: subscriptions, seats, the tunnel and its
# connector, the Mesh node, routes, enrolled devices, device profiles, and
# paid-feature tripwires.
#   --json             print one JSON object on stdout:
#                        {"ok": bool, "measured_utc": "...", "billing": "free"|"paid"|"unknown",
#                         "checks": [{"name", "ok", "expected", "actual", "detail"}]}
#                      expected/actual/detail are strings. Warnings go to stderr.
#   --require-billing  exit 2 if billing is unknown (subscriptions unreadable)
#   --pre-start        for scripts/onprem.sh preflight: cloudflared and the relay
#                      may not be running yet (no connector; any tunnel or Mesh
#                      status). Counts, names, routes and paid features stay strict.
#   --bootstrap        for setup.sh: while some resource setup.sh creates (Mesh
#                      node, either route, the Mesh device profile) doesn't exist
#                      yet, those may be missing and --pre-start applies. Once
#                      they all exist, every check is strict.
# Exit codes:
#   0  every check passed. Billing "unknown" is allowed, with a warning on stderr.
#   1  a check failed. That includes any API error other than the HTTP 403 on
#      subscriptions (billing) or Logpush (reported as unknown).
#   2  only with --require-billing: billing is unknown and nothing failed.
# "ok" is true exactly when the exit code is 0.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib.sh
. "$HERE/lib.sh"
: "${CF_NATIVE_PLISTS:=/Library/LaunchDaemons/com.cloudflare.cloudflared.plist $HOME/Library/LaunchAgents/com.cloudflare.cloudflared.plist}"
: "${CF_MESH_PROFILE_NAME:=sqllb-bench Mesh nodes}"

# connectors [--pre-start] -> lists the tunnel's connectors. Returns 1 (refuse)
# unless exactly one connector is attached and its arch is linux_*. Also returns
# 1 if a native macOS connector is attached, a cloudflared launchd plist is
# installed, or the connections API can't be read (unknown state is not a
# pass). With --pre-start, no connector at all is also fine.
connectors() {
  local r n p rc=0 native=0 pre_start=0 arch
  [ "${1:-}" = "--pre-start" ] && pre_start=1
  for p in $CF_NATIVE_PLISTS; do
    if [ -e "$p" ]; then
      echo "REFUSE: native cloudflared launchd service is installed: $p"
      rc=1; native=1
    fi
  done
  if ! r="$(cf GET "acct:cfd_tunnel/$CLOUDFLARE_TUNNEL_ID/connections")"; then
    echo "REFUSE: can't read tunnel connections: $(cf_errors "$r")"
    return 1
  fi
  jq -r '.result[] | "connector \(.id) arch=\(.arch) version=\(.client_version // .version // "?") started=\(.run_at) edges=\([.conns[]?.colo_name] | join(","))"' <<<"$r"
  n="$(jq '.result | length' <<<"$r")"
  echo "connectors: $n (expected exactly 1: the Docker cloudflared, arch linux_*)"
  if jq -e '.result[] | select((.arch // "") | startswith("darwin"))' <<<"$r" >/dev/null; then
    echo "REFUSE: a native macOS connector (darwin_*) is serving this tunnel. It can't reach 172.28.0.10,"
    echo "        so the flows Cloudflare sends to it fail."
    rc=1; native=1
  fi
  if [ "$n" -gt 1 ]; then
    echo "REFUSE: $n connectors are serving this tunnel; expected exactly 1 (the Docker cloudflared)."
    echo "        Cloudflare spreads flows across connectors, so each extra one blackholes part of the traffic."
    rc=1
  elif [ "$n" -eq 0 ]; then
    if [ "$pre_start" = 1 ]; then
      echo "connectors: none yet (allowed before start: the Docker cloudflared isn't running)"
    else
      echo "REFUSE: no connector is serving this tunnel. Is the sqllb-cloudflared container running? (scripts/onprem.sh up)"
      rc=1
    fi
  else
    arch="$(jq -r '.result[0].arch // "?"' <<<"$r")"
    case "$arch" in
      linux_*) ;;
      darwin*) ;; # reported above
      *) echo "REFUSE: the connector's arch is $arch; expected linux_* (the Docker cloudflared)."; rc=1 ;;
    esac
  fi
  if [ "$native" = 1 ]; then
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

# ------------------------------------------------------------ plan check ---
# Input: one object {NAME: {"http": "200", "body": <response object or null>}}
# per GET (see plan()). Output: {"result": <the --json object>, "exit": 0|1|2,
# "warnings": [...]}. Emails are matched, never printed, unless they are the
# Mesh identity warp_connector@<team>.cloudflareaccess.com. Device MACs and
# serials are never read into the output.
read -r -d '' PLAN_JQ <<'JQ' || true
. as $R
| def okr($n): (($R[$n].http // "000") | test("^2[0-9][0-9]$")) and ($R[$n].body.success == true);
  def code($n): ($R[$n].http // "000");
  def res($n): $R[$n].body.result;
  def apierr($n): "API error: \($n) -> HTTP \(code($n))"
    + ([$R[$n].body.errors[]? | "\(.code) \(.message)"] | if length > 0 then " (" + join("; ") + ")" else "" end);
  def chk($name; $ok; $exp; $act; $det):
    {name: $name, ok: $ok, expected: $exp, actual: ($act | tostring), detail: ($det | tostring)};
  def errchk($name; $exp; $n): chk($name; false; $exp; "unknown"; apierr($n));
  def plural($n; $w): "\($n) \($w)\(if $n == 1 then "" else "s" end)";
  def plural($n; $one; $many): "\($n) \(if $n == 1 then $one else $many end)";
  def none_or($xs): if ($xs | length) == 0 then "none" else ($xs | join(", ")) end;
  def count_of($n): [($R[$n].body.result_info.total_count // 0),
                     (res($n) | if type == "array" then length
                                elif type == "object" then ((.dex_tests // []) | length)
                                else 0 end)] | max;
  def zero($name; $n; $exp; $det0):
    if okr($n) then count_of($n) as $c
      | chk($name; $c == 0; $exp; $c; if $c == 0 then $det0 else "\($c) found: remove them to stay on Free" end)
    else errchk($name; $exp; $n) end;
  def mesh_identity: type == "string" and test("^warp_connector@[a-z0-9-]+\\.cloudflareaccess\\.com$");
  def active_connector: [.conns[]? | select(.is_pending_reconnect != true)] | length > 0;
  ([res("tunnels")[]? | select(.deleted_at == null)]) as $tunnels
| ([res("mesh")[]? | select(.deleted_at == null)]) as $nodes
| ([$nodes[] | select(.name == $mesh_name)]) as $my_nodes
| ($my_nodes[0].id // null) as $mesh_id
| ([res("routes")[]? | select(.deleted_at == null)]) as $routes
| ([res("profiles")[]?]) as $profiles
| ([$profiles[] | select(.default != true) | (.name // "(unnamed)")]) as $custom_profiles
| ([ (if ($my_nodes | length) == 0 then "Mesh node \($mesh_name)" else empty end),
     (($onprem_cidr, $vpc_cidr) as $c | if any($routes[]; .network == $c) then empty else "route \($c)" end),
     (if any($custom_profiles[]; . == $profile_name) then empty else "device profile \"\($profile_name)\"" end)
   ]) as $missing
| ($mode == "bootstrap" and ($missing | length) > 0 and okr("mesh") and okr("routes") and okr("profiles")) as $relax_presence
| ($mode == "pre-start" or $relax_presence) as $relax_runtime
| ([res("subscriptions") | if type == "array" then .[] elif type == "object" then . else empty end]) as $subs
| ([$subs[] | select((((.rate_plan.id? // "") | ascii_downcase) != "teams_free") or (.price != 0))]) as $paid
| (if okr("subscriptions") then (if ($paid | length) == 0 then "free" else "paid" end) else "unknown" end) as $billing
| "only Zero Trust Free (rate plan teams_free) at price 0" as $exp_sub
| "exactly 1 Mesh registration (identity warp_connector@...), and it is the Mesh node's connected client" as $exp_stale
| "exactly 2 routes: \($onprem_cidr) -> \($tunnel_name), \($vpc_cidr) -> \($mesh_name); no hostname routes" as $exp_routes
| [
  # 1. Subscriptions: only Zero Trust Free at price 0. HTTP 403 = billing unknown.
  (if okr("subscriptions") then
     chk("subscriptions"; ($paid | length) == 0; $exp_sub;
         none_or([$subs[] | "\(.rate_plan.id? // "?") at price \(.price // "?")"]);
         if ($paid | length) == 0 then "billing free: only Zero Trust Free"
         else "billing PAID: \(plural($paid | length; "subscription")) other than Zero Trust Free at price 0" end)
   elif code("subscriptions") == "403" then
     chk("subscriptions"; true; $exp_sub; "unreadable (HTTP 403)"; "billing unknown: this API token can't read account subscriptions")
   else errchk("subscriptions"; $exp_sub; "subscriptions") end),

  # 2. Seats: users holding an Access or Gateway seat.
  (if okr("users") then
     ([res("users")[]? | select(.access_seat == true or .gateway_seat == true)] | length) as $n
     | chk("seats"; $n < 50; "under 50 users holding an access_seat or gateway_seat (Free limit 50; warn at 45; expected 0)"; $n;
           if $n >= 50 then "at or over the Free plan limit of 50 seats"
           elif $n >= 45 then "WARNING: \($n) of 50 Free seats in use"
           else "\($n) of 50 Free seats in use (\(plural([res("users")[]?] | length; "Zero Trust user")) listed)" end)
   else errchk("seats"; "under 50 users holding an access_seat or gateway_seat"; "users") end),

  # 3. The tunnel and its connector.
  (if okr("tunnels") then
     ([$tunnels[] | select(.name == $tunnel_name)]) as $mine
     | ($mine[0] // {}) as $t
     | ((($tunnels | length) == 1) and (($mine | length) == 1) and ($t.id == $tunnel_id)
        and ($relax_runtime or $t.status == "healthy")) as $ok
     | chk("tunnel"; $ok;
           "exactly 1 Cloudflare Tunnel, \($tunnel_name) (the one in the tunnel token), "
             + (if $relax_runtime then "any status (\($mode))" else "healthy" end);
           none_or([$tunnels[] | "\(.name) (\(.status))"]);
           if ($tunnels | length) != 1 then "\(plural($tunnels | length; "tunnel")) on the account"
           elif ($mine | length) != 1 then "no tunnel is named \($tunnel_name)"
           elif $t.id != $tunnel_id then "the tunnel token in .env is for tunnel \($tunnel_id), not \($t.id)"
           elif ($ok | not) then "status \($t.status)"
           else "id \($t.id)" end)
   else errchk("tunnel"; "exactly 1 Cloudflare Tunnel, \($tunnel_name)"; "tunnels") end),

  (if okr("connections") then
     ([res("connections")[]?]) as $c
     | ([$c[] | select(active_connector)]) as $act
     | ([$c[] | select((.arch // "") | startswith("linux_"))]) as $linux
     | (if $relax_runtime then (($c | length) <= 1 and ($linux | length) == ($c | length))
        else (($c | length) == 1 and ($act | length) == 1 and ($linux | length) == 1) end) as $ok
     | chk("tunnel_connectors"; $ok;
           "exactly 1 active connector, arch linux_* (the Docker cloudflared)"
             + (if $relax_runtime then "; none is also fine (\($mode))" else "" end);
           none_or([$c[] | "\(.arch // "?") \(if active_connector then "active" else "reconnecting" end) (\(plural([.conns[]?] | length; "edge connection")))"]);
           if ($c | length) > 1 then "\(plural($c | length; "connector")): Cloudflare spreads flows across them, and only the Docker one reaches 172.28.0.10"
           elif ($c | length) == 1 and ($linux | length) == 0 then "the connector is \($c[0].arch // "?"), not linux_* (a native macOS one is darwin_*: README section C)"
           elif ($c | length) == 0 then (if $relax_runtime then "no connector yet" else "no connector: is the sqllb-cloudflared container running?" end)
           elif ($act | length) == 0 and ($relax_runtime | not) then "the connector has no active edge connection"
           else "connector \($c[0].id)" end)
   else errchk("tunnel_connectors"; "exactly 1 active connector, arch linux_*"; "connections") end),

  # 4. The Mesh node, and no stale Mesh registrations.
  (if okr("mesh") then
     ($my_nodes[0] // {}) as $m
     | (if $relax_presence then (($nodes | length) <= 1 and ($my_nodes | length) == ($nodes | length))
        else (($nodes | length) == 1 and ($my_nodes | length) == 1 and ($relax_runtime or $m.status == "healthy")) end) as $ok
     | chk("mesh_node"; $ok;
           "exactly 1 Mesh node, \($mesh_name), "
             + (if $relax_presence then "or none yet (bootstrap)" elif $relax_runtime then "any status (\($mode))" else "healthy" end);
           none_or([$nodes[] | "\(.name) (\(.status))"]);
           if ($nodes | length) > 1 then "\(plural($nodes | length; "Mesh node")): delete the extras (README: Removing a stale Mesh node)"
           elif ($nodes | length) == 1 and ($my_nodes | length) == 0 then "the Mesh node isn't named \($mesh_name)"
           elif ($nodes | length) == 0 then (if $relax_presence then "not created yet (setup.sh step 3 creates it)" else "no Mesh node" end)
           elif ($ok | not) then "status \($m.status)"
           else "id \($m.id)" end)
   else errchk("mesh_node"; "exactly 1 Mesh node, \($mesh_name)"; "mesh") end),

  (if (okr("registrations") | not) then errchk("mesh_stale_nodes"; $exp_stale; "registrations")
   elif $mesh_id != null and (okr("mesh_conns") | not) then errchk("mesh_stale_nodes"; $exp_stale; "mesh_conns")
   else
     ([res("registrations")[]? | select(.user.email? | mesh_identity)]) as $regs
     | (if $mesh_id == null then [] else [res("mesh_conns")[]? | .id] end) as $clients
     # Stale: a Mesh registration that isn't the node's connected client. While
     # nothing is connected, every registration but the most recently seen one.
     | (if ($clients | length) > 0 then [$regs[] | select((.device.id // .id) as $d | any($clients[]; . == $d) | not)]
        elif $mesh_id == null then $regs
        else ($regs | sort_by(.last_seen_at // "") | reverse | .[1:]) end) as $stale
     | (if $relax_runtime then (($clients | length) <= 1 and ($stale | length) == 0)
        else (($clients | length) == 1 and ($regs | length) == 1 and ($stale | length) == 0) end) as $ok
     | chk("mesh_stale_nodes"; $ok;
           $exp_stale + (if $relax_runtime then "; the node may be offline or not enrolled yet (\($mode))" else "" end);
           "\(plural($regs | length; "Mesh registration")), \(plural($clients | length; "connected client")), \($stale | length) stale";
           if ($stale | length) > 0 then "stale: " + ([$stale[] | "registration \(.id) (last seen \(.last_seen_at // "?"))"] | join(", ")) + ". README: Removing a stale Mesh node"
           elif ($clients | length) > 1 then "the Mesh node has \($clients | length) connected clients"
           elif ($clients | length) == 0 then (if ($regs | length) == 0 then "no Mesh registration yet" else "the Mesh node has no connected client (relay offline?)" end)
           elif ($regs | length) == 0 then "the connected client has no active registration"
           else "device \($clients[0])" end)
   end),

  # 5. Routes: exactly the two sqllb-bench CIDRs, no hostname routes.
  (if (okr("routes") | not) then errchk("routes"; $exp_routes; "routes")
   elif (okr("hostname_routes") | not) then errchk("routes"; $exp_routes; "hostname_routes")
   else
     ([res("hostname_routes")[]? | select(.deleted_at == null)] | length) as $nh
     | [{network: $onprem_cidr, id: $tunnel_id}, {network: $vpc_cidr, id: $mesh_id}] as $want
     | ([$routes[] | .network as $n | select(any($want[]; .network == $n) | not)]) as $extra
     | ([$routes[].network] | length != (unique | length)) as $dup
     | ([$want[] | . as $w | select([$routes[] | select(.network == $w.network and $w.id != null and .tunnel_id == $w.id)] | length != 1) | .network]) as $wrong
     | (if $relax_presence then (($extra | length) == 0 and ($dup | not) and $nh == 0)
        else (($routes | length) == 2 and ($extra | length) == 0 and ($wrong | length) == 0 and $nh == 0) end) as $ok
     | chk("routes"; $ok; $exp_routes + (if $relax_presence then "; either may be missing (bootstrap)" else "" end);
           none_or([$routes[] | "\(.network) -> \(.tunnel_name // .tunnel_id)"]) + (if $nh > 0 then "; \(plural($nh; "hostname route"))" else "" end);
           if ($extra | length) > 0 then "extra: " + ([$extra[] | .network] | join(", "))
           elif $nh > 0 then "\(plural($nh; "hostname route")); expected none"
           elif $dup then "a CIDR is routed more than once"
           elif ($ok | not) then "missing or pointing elsewhere: " + ($wrong | join(", "))
           elif ($wrong | length) > 0 then "not created yet or pointing elsewhere (setup.sh fixes it): " + ($wrong | join(", "))
           else "ok" end)
   end),

  # 6. Every enrolled device is a Mesh node.
  (if okr("registrations") then
     ([res("registrations")[]?]) as $all
     | ([$all[] | select(.user.email? | mesh_identity | not)]) as $bad
     | chk("device_identities"; ($bad | length) == 0;
           "every enrolled device has the Mesh identity warp_connector@<team>.cloudflareaccess.com";
           "\(plural($all | length; "enrolled device")): "
             + none_or([$all[] | .user.email? | select(mesh_identity)] | unique)
             + (if ($bad | length) > 0 then "; \($bad | length) with another identity (redacted)" else "" end);
           if ($bad | length) > 0 then "registrations with a non-Mesh identity: " + ([$bad[] | .id] | join(", ")) else "ok" end)
   else errchk("device_identities"; "every enrolled device has the Mesh identity warp_connector@..."; "registrations") end),

  # 7. Device profiles: the default + the Mesh-node profile.
  (if okr("profiles") then
     ([$profiles[] | select(.default == true)] | length) as $nd
     | (if $relax_presence then ($nd == 1 and ($custom_profiles | length) <= 1 and all($custom_profiles[]; . == $profile_name))
        else ($nd == 1 and $custom_profiles == [$profile_name]) end) as $ok
     | chk("device_profiles"; $ok;
           "the default profile + \"\($profile_name)\"" + (if $relax_presence then " (or the default alone: bootstrap)" else "" end);
           ([range($nd) | "default"] + [$custom_profiles[] | "\"\(.)\""]) | none_or(.);
           if $ok then "ok" elif $nd != 1 then "\(plural($nd; "default profile")) listed" else "unexpected profile set" end)
   else errchk("device_profiles"; "the default profile + \"\($profile_name)\""; "profiles") end),

  # 8. Paid-feature tripwires: all zero / unset.
  zero("zones"; "zones"; "0 zones"; "none visible to this token (it lists only zones it can read)"),
  zero("proxy_endpoints"; "proxy_endpoints"; "0 Gateway proxy endpoints"; "none"),
  zero("infrastructure_targets"; "infrastructure_targets"; "0 Access infrastructure targets"; "none"),
  zero("access_apps"; "access_apps"; "0 Access applications"; "none"),
  zero("dex_tests"; "dex_tests"; "0 DEX tests"; "none"),
  (if okr("gateway_rules") then
     ([res("gateway_rules")[]? | select(.action == "egress" and .deleted_at == null)] | length) as $c
     | chk("gateway_egress_rules"; $c == 0; "0 Gateway egress policies (dedicated egress IPs are not in Free)"; $c;
           if $c == 0 then "none (\(plural([res("gateway_rules")[]?] | length; "Gateway policy"; "Gateway policies")) in total)" else "\(plural($c; "egress policy"; "egress policies")) found" end)
   else errchk("gateway_egress_rules"; "0 Gateway egress policies"; "gateway_rules") end),
  (if okr("gateway_config") then
     (res("gateway_config").settings // {}) as $s
     | ($s.browser_isolation // null) as $bi
     | ($s.antivirus // null) as $av
     | ($s.tls_decrypt // null) as $tls
     | chk("gateway_browser_isolation";
           [$bi.url_browser_isolation_enabled?, $bi.non_identity_enabled?] | any(. == true) | not;
           "unset (Browser Isolation is not in Free)";
           if $bi == null then "unset" else ($bi | {url_browser_isolation_enabled, non_identity_enabled} | tojson) end;
           "Gateway settings: browser_isolation"),
       chk("gateway_antivirus";
           [$av.enabled_download_phase?, $av.enabled_upload_phase?] | any(. == true) | not;
           "unset";
           if $av == null then "unset" else ($av | {enabled_download_phase, enabled_upload_phase} | tojson) end;
           "Gateway settings: antivirus"),
       chk("gateway_tls_decryption";
           ($tls.enabled? == true) | not;
           "unset";
           if $tls == null then "unset" else ($tls | {enabled} | tojson) end;
           "Gateway settings: tls_decrypt")
   else errchk("gateway_browser_isolation"; "unset"; "gateway_config"),
        errchk("gateway_antivirus"; "unset"; "gateway_config"),
        errchk("gateway_tls_decryption"; "unset"; "gateway_config") end),
  (if okr("logpush") then
     count_of("logpush") as $c
     | chk("logpush_jobs"; $c == 0; "0 Logpush jobs"; $c; if $c == 0 then "none" else "\(plural($c; "Logpush job")) found" end)
   elif code("logpush") == "403" then
     chk("logpush_jobs"; true; "0 Logpush jobs"; "unknown (HTTP 403)"; "this API token can't read Logpush jobs; not counted as a failure")
   else errchk("logpush_jobs"; "0 Logpush jobs"; "logpush") end)
  ]
  + (if $mode == "bootstrap" then
       [chk("account_state"; true; "bootstrap (setup.sh hasn't created everything yet) or fully set up";
            if $relax_presence then "bootstrap" else "fully set up" end;
            if $relax_presence then "not created yet: " + ($missing | join(", ")) + ". Those may be missing and nothing needs to be running yet; everything else is checked strictly"
            else "every sqllb-bench resource exists, so every check is strict" end)]
     else [] end)
| . as $checks
| ([$checks[] | select(.ok | not)]) as $failed
| (if ($failed | length) > 0 then 1 elif $rb == "1" and $billing == "unknown" then 2 else 0 end) as $exit
| {result: {ok: ($exit == 0), measured_utc: $now, billing: $billing, checks: $checks},
   exit: $exit,
   warnings: [
     (if $billing == "unknown" then
        "billing unknown: account subscriptions returned HTTP \(code("subscriptions")), so this check can't rule out a paid subscription"
        + (if $rb == "1" then "" else " (allowed; --require-billing makes this exit 2)" end)
      else empty end),
     ($checks[] | select(.name == "seats" and .ok and ((.actual | tonumber? // 0) >= 45)) | "seats: \(.actual) of the 50 Free seats are in use"),
     ($checks[] | select(.name == "logpush_jobs" and .actual == "unknown (HTTP 403)") | "logpush_jobs: unknown (HTTP 403); not counted as a failure")
   ]}
JQ

read -r -d '' PLAN_TEXT_JQ <<'JQ' || true
.result as $r
| "Cloudflare Free-plan check, measured \($r.measured_utc), billing: \($r.billing)",
  ($r.checks[] | if .ok then "  PASS  \(.name): \(.actual)"
                 else "  FAIL  \(.name): \(.actual)\n          expected: \(.expected)\n          \(.detail)" end),
  (if .exit == 0 then "plan: OK (\($r.checks | length) checks passed)"
   elif .exit == 2 then "plan: billing is unknown and --require-billing was given (exit 2)"
   else "plan: FAIL (\([$r.checks[] | select(.ok | not)] | length) of \($r.checks | length) checks failed: \([$r.checks[] | select(.ok | not) | .name] | join(", ")))" end)
JQ

# plan_get NAME one|all PATH -> GET PATH (all: every page) into
# $PLAN_TMP/r/NAME.json as {"NAME": {"http": "...", "body": <object or null>}}.
plan_get() {
  local name="$1" how="$2" path="$3" b="" b_http="000" f="$PLAN_TMP/r/$1.json"
  if [ "$how" = all ]; then cf_get_all b "$path" || true; else cf_get b "$path" || true; fi
  # shellcheck disable=SC2016 # jq program text
  if ! printf '%s' "$b" | jq -c --arg n "$name" --arg h "$b_http" \
      '{($n): {http: $h, body: (if type == "object" then . else null end)}}' >"$f" 2>/dev/null || [ ! -s "$f" ]; then
    jq -nc --arg n "$name" --arg h "$b_http" '{($n): {http: $h, body: null}}' >"$f"
  fi
}

# plan_report JSON_FLAG -> prints $PLAN_TMP/out.json (the --json object, or a
# table), warnings to stderr; returns the plan exit code.
plan_report() {
  local out="$PLAN_TMP/out.json"
  jq -r '.warnings[] | "WARN: \(.)"' "$out" >&2
  if [ "$1" = 1 ]; then jq -c '.result' "$out"; else jq -r "$PLAN_TEXT_JQ" "$out"; fi
  return "$(jq -r '.exit' "$out")"
}

plan() {
  local json=0 require_billing=0 mode=strict a now mesh_id
  for a in "$@"; do
    case "$a" in
      --json) json=1 ;;
      --require-billing) require_billing=1 ;;
      --pre-start|--bootstrap)
        [ "$mode" = strict ] || { echo "status.sh plan: --pre-start and --bootstrap are exclusive" >&2; return 1; }
        mode="${a#--}" ;;
      *) echo "usage: status.sh plan [--json] [--require-billing] [--pre-start|--bootstrap]" >&2; return 1 ;;
    esac
  done
  now="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  PLAN_TMP="$(umask 077 && mktemp -d)"
  trap 'rm -rf "$PLAN_TMP"' EXIT
  mkdir "$PLAN_TMP/r"

  # Configuration problems still produce one JSON object. Only cf_init's
  # "missing KEY in FILE" lines are shown: nothing else from it could hold a value.
  if ! cf_init 2>"$PLAN_TMP/init.err" \
      || ! [[ "${CLOUDFLARE_ACCOUNT_ID:-}" =~ ^[A-Za-z0-9-]+$ ]] || ! [[ "${CLOUDFLARE_TUNNEL_ID:-}" =~ ^[A-Za-z0-9-]+$ ]]; then
    grep -E '^(missing [A-Z_]+ in |CLOUDFLARE_TUNNEL_TOKEN in )' "$PLAN_TMP/init.err" >&2 || true
    # shellcheck disable=SC2016 # jq program text
    jq -n --arg now "$now" --arg det "$(grep -E '^(missing [A-Z_]+ in |CLOUDFLARE_TUNNEL_TOKEN in )' "$PLAN_TMP/init.err" | head -3 | paste -sd ';' - || true)" '
      {result: {ok: false, measured_utc: $now, billing: "unknown", checks: [{name: "config", ok: false,
         expected: "CLOUDFLARE_API_TOKEN and CLOUDFLARE_TUNNEL_TOKEN (or CLOUDFLARE_ACCOUNT_ID + CLOUDFLARE_TUNNEL_ID) in the main checkout .env",
         actual: "missing or invalid", detail: (if $det == "" then "account or tunnel id could not be derived" else $det end)}]},
       exit: 1, warnings: []}' >"$PLAN_TMP/out.json"
    plan_report "$json"
    return
  fi

  plan_get subscriptions one "acct:subscriptions"
  plan_get users all "acct:access/users?per_page=100"
  plan_get tunnels all "acct:cfd_tunnel?is_deleted=false&per_page=100"
  plan_get connections one "acct:cfd_tunnel/$CLOUDFLARE_TUNNEL_ID/connections"
  plan_get mesh all "acct:warp_connector?is_deleted=false&per_page=100"
  mesh_id="$(jq -r --arg n "$CF_MESH_NODE_NAME" '[.mesh.body.result[]? | select(.name == $n and .deleted_at == null)][0].id // empty' "$PLAN_TMP/r/mesh.json")"
  if [ -n "$mesh_id" ]; then
    plan_get mesh_conns one "acct:warp_connector/$mesh_id/connections"
  fi
  plan_get routes all "acct:teamnet/routes?is_deleted=false&per_page=100"
  plan_get hostname_routes all "acct:zerotrust/routes/hostname?per_page=100"
  plan_get registrations all "acct:devices/registrations?per_page=100"
  plan_get profiles all "acct:devices/policies?per_page=100"
  plan_get zones one "/zones?account.id=$CLOUDFLARE_ACCOUNT_ID&per_page=50"
  plan_get proxy_endpoints one "acct:gateway/proxy_endpoints"
  plan_get infrastructure_targets one "acct:infrastructure/targets?per_page=50"
  plan_get access_apps one "acct:access/apps?per_page=50"
  plan_get dex_tests one "acct:dex/devices/dex_tests?per_page=50"
  plan_get gateway_rules one "acct:gateway/rules"
  plan_get gateway_config one "acct:gateway/configuration"
  plan_get logpush one "acct:logpush/jobs"

  jq -s 'add' "$PLAN_TMP"/r/*.json \
    | jq -c --arg now "$now" --arg mode "$mode" --arg rb "$require_billing" \
        --arg tunnel_name "$CF_TUNNEL_NAME" --arg tunnel_id "$CLOUDFLARE_TUNNEL_ID" --arg mesh_name "$CF_MESH_NODE_NAME" \
        --arg onprem_cidr "$CF_ONPREM_CIDR" --arg vpc_cidr "$CF_VPC_CIDR" --arg profile_name "$CF_MESH_PROFILE_NAME" \
        "$PLAN_JQ" >"$PLAN_TMP/out.json"
  plan_report "$json"
}

case "${1:-all}" in
  connectors)
    case "${2:-}" in ""|--pre-start) ;; *) echo "usage: status.sh connectors [--pre-start]" >&2; exit 1 ;; esac
    cf_init; connectors "${2:-}" ;;
  plan) shift; plan "$@" ;;
  --json) cf_init; summary_json ;;
  all) cf_init
       summary_json | jq -r '
      "tunnel \(.tunnel.name) \(.tunnel.status) warp-routing=\(.tunnel.warp_routing)",
      (.routes[] | "route \(.network) -> \(.tunnel_name // .tunnel_id)"),
      "mesh node: \(.mesh_node // "none" | tostring)",
      "mesh device profile: \(.mesh_device_profile // "none" | tostring)",
      "connectivity: \(.connectivity | tostring)",
      "device settings: \(.device_settings | tostring)"'
       connectors ;;
  *) echo "usage: status.sh [connectors [--pre-start]|plan [--json] [--require-billing] [--pre-start|--bootstrap]|--json]" >&2; exit 1 ;;
esac
