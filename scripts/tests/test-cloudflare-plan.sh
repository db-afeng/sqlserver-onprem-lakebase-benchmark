#!/usr/bin/env bash
# shellcheck disable=SC2016 # eval assertions and jq filters are single-quoted on purpose
# status.sh plan: the read-only Free-plan guard (scripts/cloudflare/README.md,
# "Staying on the Free plan"), plus its wiring into onprem.sh preflight and
# setup.sh, the tightened `connectors` check, and the installed harness copy.
# Hermetic: the fake curl serves live-shaped fixtures (lib.sh) that each case
# changes; nothing reaches Cloudflare.
# shellcheck source=lib.sh
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

STATUS="$REPO/scripts/cloudflare/status.sh"
export CHECKS="subscriptions seats tunnel tunnel_connectors mesh_node mesh_stale_nodes routes device_identities device_profiles zones proxy_endpoints infrastructure_targets access_apps dex_tests gateway_egress_rules gateway_browser_isolation gateway_antivirus gateway_tls_decryption logpush_jobs"

one_json()   { jq -se 'length == 1 and (.[0] | type == "object")' <<<"$OUT" >/dev/null; }
shape_ok()   { jq -e '(keys == ["billing","checks","measured_utc","ok"]) and (.ok | type == "boolean")
                      and (.billing | IN("free","paid","unknown")) and (.measured_utc | test("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}Z$"))
                      and all(.checks[]; (keys == ["actual","detail","expected","name","ok"]) and (.ok | type == "boolean")
                              and ([.actual, .expected, .detail, .name] | all(type == "string")))' <<<"$OUT" >/dev/null; }
billing_is() { [ "$(jq -r .billing <<<"$OUT")" = "$1" ]; }
top_ok()     { [ "$(jq -r .ok <<<"$OUT")" = "$1" ]; }
check_ok()   { [ "$(jq -r --arg n "$1" '[.checks[] | select(.name == $n) | .ok] | if length == 1 then .[0] else "missing" end' <<<"$OUT")" = "$2" ]; }
only_failed() { [ "$(jq -r '[.checks[] | select(.ok | not) | .name] | join(" ")' <<<"$OUT")" = "$1" ]; }
no_writes()  { [ ! -s "$CAPTURE/cf-writes" ]; }
plan_json()  { run_split "$STATUS" plan --json "$@"; }
users() { # N SEAT_FIELD -> users fixture with N users holding that seat (split over 2 pages when N > 30)
  local n="$1" seat="$2" p1 p2
  p1=$(( n > 30 ? 30 : n )); p2=$(( n - p1 ))
  jq -n --argjson n "$p1" --argjson total "$n" --arg seat "$seat" '{success: true, errors: [], messages: [],
    result: [range($n) | {id: "u\(.)", email: "person\(.)@example.com", access_seat: ($seat == "access_seat"), gateway_seat: ($seat == "gateway_seat"), seat_uid: "s\(.)"}],
    result_info: {page: 1, per_page: 30, count: $n, total_count: $total, total_pages: (if $total > 30 then 2 else 1 end)}}' | cf_fixture access__users
  rm -f "$FAKE_CF_DIR/access__users.page2.json"
  if [ "$p2" -gt 0 ]; then
    jq -n --argjson n "$p2" --argjson total "$n" --arg seat "$seat" '{success: true, errors: [], messages: [],
      result: [range($n) | {id: "v\(.)", email: "other\(.)@example.com", access_seat: ($seat == "access_seat"), gateway_seat: ($seat == "gateway_seat")}],
      result_info: {page: 2, per_page: 30, count: $n, total_count: $total, total_pages: 2}}' | cf_fixture access__users.page2
  fi
}

echo "plan --json on responses shaped like the live account"
cf_reset; : >"$ARGV_LOG"; : >"$CAPTURE/curl-headers"
plan_json
expect "exit 0" [ "$RC" = 0 ]
expect "stdout is exactly one JSON object" one_json
expect "  ... with exactly the documented keys and string fields" shape_ok
expect "billing unknown (subscriptions 403), ok true" eval 'billing_is unknown && top_ok true'
expect "every check present and passing" eval 'for c in $CHECKS; do check_ok "$c" true || exit 1; done'
expect "no account_state entry outside --bootstrap" check_ok account_state missing
expect "billing warning on stderr" grep -qF "WARN: billing unknown" <<<"$ERR"
expect "  ... and nothing but warnings on stderr" eval '! grep -qv "^WARN: " <<<"$ERR"'
expect "logpush 403 is unknown, not a failure" eval '[ "$(jq -r ".checks[] | select(.name == \"logpush_jobs\") | .actual" <<<"$OUT")" = "unknown (HTTP 403)" ]'
expect "only GET requests" eval 'no_writes && ! grep -E "^curl .* -X (POST|PUT|PATCH|DELETE) " "$ARGV_LOG"'
expect_argv_clean "no API token / tunnel token on any argv"
expect "API token reached curl as the Authorization header (fd)" grep -qxF -- "Authorization: Bearer $S_API" "$CAPTURE/curl-headers"
expect "Mesh identity shown, no other email" eval 'has "warp_connector@test-team.cloudflareaccess.com" && [ -z "$(grep -oE "[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+" <<<"$OUT" | grep -v "^warp_connector@")" ]'

run "$STATUS" plan
expect "text mode: exit 0, PASS lines and an OK summary" eval '[ "$RC" = 0 ] && has "  PASS  seats: 0" && has "plan: OK (19 checks passed)"'

echo "billing"
cf_reset
plan_json --require-billing
expect "billing 403 + --require-billing -> exit 2, ok false" eval '[ "$RC" = 2 ] && billing_is unknown && top_ok false && only_failed ""'
cf_fixture subscriptions <<<'{"success":true,"errors":[],"messages":[],"result":[{"id":"sub-1","rate_plan":{"id":"teams_free","public_name":"Cloudflare Zero Trust"},"price":0,"currency":"USD","frequency":"monthly","state":"Paid"}]}'
plan_json --require-billing
expect "readable Zero Trust Free at price 0 -> billing free, exit 0 even with --require-billing" eval '[ "$RC" = 0 ] && billing_is free && top_ok true'
expect "  ... and no billing warning" eval '! grep -qF "billing unknown" <<<"$ERR"'
cf_fixture subscriptions <<<'{"success":true,"errors":[],"messages":[],"result":[{"id":"sub-1","rate_plan":{"id":"teams_free"},"price":0,"currency":"USD"},{"id":"sub-2","rate_plan":{"id":"teams_standard","public_name":"Cloudflare Zero Trust Standard"},"price":7,"currency":"USD","frequency":"monthly"}]}'
plan_json
expect "a paid subscription -> exit 1, billing paid" eval '[ "$RC" = 1 ] && billing_is paid && top_ok false && only_failed subscriptions'
cf_fixture subscriptions <<<'{"success":true,"errors":[],"messages":[],"result":[{"id":"sub-1","rate_plan":{"id":"teams_free"},"price":3,"currency":"USD"}]}'
plan_json
expect "the Free rate plan at a non-zero price -> billing paid" eval '[ "$RC" = 1 ] && billing_is paid'
cf_fixture subscriptions 500 <<<'{"success":false,"errors":[{"code":10001,"message":"Internal error"}],"result":null}'
plan_json
expect "subscriptions HTTP 500 (not a 403) -> exit 1" eval '[ "$RC" = 1 ] && only_failed subscriptions && billing_is unknown'

echo "non-billing API errors fail"
cf_reset
cf_fixture access__users 403 <<<"$DENIED"
plan_json
expect "users 403 -> exit 1 (only subscriptions and Logpush may be 403)" eval '[ "$RC" = 1 ] && only_failed seats && has "HTTP 403"'
cf_reset
cf_fixture zones 000 <<<''
plan_json
expect "no response at all (curl failure) -> exit 1" eval '[ "$RC" = 1 ] && only_failed zones'
cf_reset
cf_fixture gateway__configuration 200 <<<'<html>not json</html>'
plan_json
expect "non-JSON body -> exit 1 for every check using it" eval '[ "$RC" = 1 ] && only_failed "gateway_browser_isolation gateway_antivirus gateway_tls_decryption"'
plan_json --require-billing
expect "a failure wins over --require-billing (exit 1, not 2)" [ "$RC" = 1 ]

echo "seats"
cf_reset
users 50 access_seat
plan_json
expect "50 access seats (over 2 pages) -> exit 1" eval '[ "$RC" = 1 ] && only_failed seats && [ "$(jq -r ".checks[] | select(.name == \"seats\") | .actual" <<<"$OUT")" = 50 ]'
expect "  ... and no user email in the output" eval '! grep -qE "(person|other)[0-9]+@example.com" <<<"$OUT"'
users 45 gateway_seat
plan_json
expect "45 gateway seats -> exit 0 with a seats warning" eval '[ "$RC" = 0 ] && grep -qF "WARN: seats: 45 of the 50 Free seats" <<<"$ERR"'
users 49 none
plan_json
expect "49 users without a seat -> 0 seats, exit 0" eval '[ "$RC" = 0 ] && [ "$(jq -r ".checks[] | select(.name == \"seats\") | .actual" <<<"$OUT")" = 0 ]'

echo "tunnel and connectors"
cf_reset
TWO="$(connections_json linux_arm64 linux_amd64)"
FAKE_CONNECTIONS="$TWO" plan_json
expect "a second connector -> exit 1" eval '[ "$RC" = 1 ] && only_failed tunnel_connectors'
FAKE_CONNECTIONS="$TWO" run "$STATUS" connectors
expect "connectors (tightened): 2 linux connectors -> exit 1" eval '[ "$RC" = 1 ] && has "REFUSE: 2 connectors"'
NONE="$(connections_json)"
jq '.result = []' "$NONE" >"$NONE.x" && mv "$NONE.x" "$NONE"
FAKE_CONNECTIONS="$NONE" run "$STATUS" connectors
expect "connectors: none -> exit 1" eval '[ "$RC" = 1 ] && has "REFUSE: no connector"'
FAKE_CONNECTIONS="$NONE" run "$STATUS" connectors --pre-start
expect "connectors --pre-start: none -> exit 0" [ "$RC" = 0 ]
FAKE_CONNECTIONS="$(connections_json windows_amd64)" run "$STATUS" connectors
expect "connectors: one non-linux connector -> exit 1" eval '[ "$RC" = 1 ] && has "expected linux_*"'
FAKE_CONNECTIONS="$NONE" plan_json
expect "plan: no connector -> exit 1" eval '[ "$RC" = 1 ] && only_failed tunnel_connectors'
FAKE_CONNECTIONS="$NONE" plan_json --pre-start
expect "plan --pre-start: no connector -> exit 0" [ "$RC" = 0 ]
FAKE_CONNECTIONS="$TWO" plan_json --pre-start
expect "plan --pre-start: a second connector still fails" eval '[ "$RC" = 1 ] && only_failed tunnel_connectors'
cf_edit cfd_tunnel '.result += [.result[0] | .id = "tun-2" | .name = "another"] | .result_info.total_count = 2'
plan_json
expect "a second tunnel -> exit 1" eval '[ "$RC" = 1 ] && only_failed tunnel'
cf_reset
cf_edit cfd_tunnel '.result[0].status = "degraded"'
plan_json
expect "tunnel degraded -> exit 1; --pre-start allows it" eval '[ "$RC" = 1 ] && only_failed tunnel && { plan_json --pre-start; [ "$RC" = 0 ]; }'

echo "Mesh node"
cf_reset
cf_edit devices__registrations '.result += [.result[0] | .id = "dev-old" | .device.id = "dev-old" | .last_seen_at = "2026-12-20T00:00:00Z"] | .result_info.count = 2'
plan_json
expect "a stale Mesh registration -> exit 1, naming the stale device" eval '[ "$RC" = 1 ] && only_failed mesh_stale_nodes && has "registration dev-old (last seen 2026-12-20T00:00:00Z)"'
plan_json --pre-start
expect "  ... also with --pre-start" eval '[ "$RC" = 1 ] && only_failed mesh_stale_nodes'
cf_reset
cf_edit warp_connector '.result += [.result[0] | .id = "mesh-old" | .status = "down"] | .result_info.total_count = 2'
plan_json
expect "a second (down) Mesh node -> exit 1" eval '[ "$RC" = 1 ] && only_failed mesh_node'
cf_reset
cf_edit warp_connector '.result[0].status = "down"'
cf_fixture warp_connector__mesh-test__connections <<<'{"success":true,"errors":[],"messages":[],"result":[]}'
plan_json
expect "Mesh node down -> exit 1" eval '[ "$RC" = 1 ] && only_failed "mesh_node mesh_stale_nodes"'
plan_json --pre-start
expect "Mesh node down -> --pre-start allows it (relay may not be up)" [ "$RC" = 0 ]

echo "routes, devices, profiles"
cf_reset
cf_edit teamnet__routes '.result += [{id: "route-x", tun_type: "cfd_tunnel", network: "192.168.50.0/24", tunnel_id: "tun-test", tunnel_name: "onprem-sqlserver", deleted_at: null, virtual_network_id: "vnet-test"}]'
plan_json
expect "an extra route -> exit 1" eval '[ "$RC" = 1 ] && only_failed routes && has "extra: 192.168.50.0/24"'
cf_reset
cf_edit teamnet__routes '(.result[] | select(.network == "10.20.0.0/16")) |= (.tunnel_id = "tun-test" | .tunnel_name = "onprem-sqlserver")'
plan_json
expect "10.20.0.0/16 pointing at the tunnel, not the Mesh node -> exit 1" eval '[ "$RC" = 1 ] && only_failed routes'
cf_reset
cf_fixture zerotrust__routes__hostname <<<'{"success":true,"errors":[],"result":[{"id":"h1","hostname":"db.internal","tunnel_id":"tun-test","deleted_at":null}]}'
plan_json
expect "a hostname route -> exit 1" eval '[ "$RC" = 1 ] && only_failed routes'
cf_reset
cf_edit devices__registrations '.result += [{id: "reg-laptop", device: {id: "dev-laptop", name: "someones-mbp"}, user: {email: "someone@example.com"}, mac_address: "02:00:5e:10:00:01", serial_number: "C02SERIAL123", last_seen_at: "2026-12-23T00:00:00Z"}]'
plan_json
expect "a person's device -> exit 1 (device_identities)" eval '[ "$RC" = 1 ] && only_failed device_identities && has "reg-laptop"'
expect "  ... without printing their email, MAC or serial" eval '! grep -qE "someone@example.com|02:00:5e:10:00:01|C02SERIAL123|someones-mbp" <<<"$OUT"'
cf_reset
cf_edit devices__policies '.result += [{policy_id: "p3", name: "Laptops", default: false}]'
plan_json
expect "an extra device profile -> exit 1" eval '[ "$RC" = 1 ] && only_failed device_profiles'

echo "paid-feature tripwires"
for tw in "zones:zones" "gateway__proxy_endpoints:proxy_endpoints" "infrastructure__targets:infrastructure_targets" "access__apps:access_apps"; do
  cf_reset
  cf_edit "${tw%%:*}" '.result = [{id: "x1", name: "tripwire"}] | if .result_info then .result_info.total_count = 1 | .result_info.count = 1 else . end'
  plan_json
  expect "one ${tw##*:} -> exit 1" eval '[ "$RC" = 1 ] && only_failed "${tw##*:}"'
done
cf_reset
cf_edit dex__devices__dex_tests '.result.dex_tests = [{test_id: "t1", name: "ping"}] | .result_info.total_count = 1'
plan_json
expect "one DEX test -> exit 1" eval '[ "$RC" = 1 ] && only_failed dex_tests'
cf_reset
cf_edit gateway__rules '.result += [{id: "rule-3", name: "egress via dedicated IP", action: "egress", enabled: true, deleted_at: null}]'
plan_json
expect "a Gateway egress policy -> exit 1" eval '[ "$RC" = 1 ] && only_failed gateway_egress_rules'
for gs in 'browser_isolation = {url_browser_isolation_enabled: true}|gateway_browser_isolation' \
          'antivirus = {enabled_download_phase: true, enabled_upload_phase: false}|gateway_antivirus' \
          'tls_decrypt.enabled = true|gateway_tls_decryption'; do
  cf_reset
  cf_edit gateway__configuration ".result.settings.${gs%%|*}"
  plan_json
  expect "${gs##*|} set -> exit 1" eval '[ "$RC" = 1 ] && only_failed "${gs##*|}"'
done
cf_reset
cf_edit gateway__configuration '.result.settings.antivirus = {enabled_download_phase: false, enabled_upload_phase: false, fail_closed: false}'
plan_json
expect "antivirus present but all off -> still passes" [ "$RC" = 0 ]
cf_reset
cf_fixture logpush__jobs <<<'{"success":true,"errors":[],"messages":[],"result":[{"id":1,"dataset":"gateway_dns","enabled":true}]}'
plan_json
expect "a readable Logpush job -> exit 1" eval '[ "$RC" = 1 ] && only_failed logpush_jobs'

echo "plan --bootstrap (setup.sh) and the setup.sh guard"
bootstrap_account() { # nothing setup.sh creates exists yet, cloudflared not running
  cf_reset
  cf_edit warp_connector '.result = [] | .result_info.total_count = 0'
  cf_edit teamnet__routes '.result = [] | .result_info.total_count = 0'
  cf_edit devices__registrations '.result = [] | .result_info.count = 0'
  cf_edit devices__policies '.result = [.result[] | select(.default)] | .result_info.total_count = 1'
  cf_edit cfd_tunnel '.result[0].status = "inactive"'
  cf_fixture cfd_tunnel__tun-test__connections <<<'{"success":true,"errors":[],"messages":[],"result":[]}'
}
bootstrap_account
plan_json
expect "fresh account, strict plan -> exit 1" [ "$RC" = 1 ]
plan_json --bootstrap
expect "fresh account, --bootstrap -> exit 0, account_state bootstrap" eval '[ "$RC" = 0 ] && check_ok account_state true && has "\"actual\":\"bootstrap\""'
cf_fixture zones <<<'{"success":true,"errors":[],"result":[{"id":"z1","name":"example.com"}],"result_info":{"total_count":1}}'
plan_json --bootstrap
expect "fresh account with a zone, --bootstrap -> exit 1" eval '[ "$RC" = 1 ] && only_failed zones'
bootstrap_account
cf_edit teamnet__routes '.result = [{id: "r9", network: "192.168.9.0/24", tunnel_id: "tun-test", tunnel_name: "onprem-sqlserver", deleted_at: null}]'
plan_json --bootstrap
expect "fresh account with a foreign route, --bootstrap -> exit 1" eval '[ "$RC" = 1 ] && only_failed routes'
bootstrap_account
cf_edit devices__registrations '.result = [{id: "dev-orphan", device: {id: "dev-orphan"}, user: {email: "warp_connector@test-team.cloudflareaccess.com"}}]'
plan_json --bootstrap
expect "fresh account with an orphaned Mesh registration, --bootstrap -> exit 1" eval '[ "$RC" = 1 ] && only_failed mesh_stale_nodes'
cf_reset
cf_fixture cfd_tunnel__tun-test__connections <<<'{"success":true,"errors":[],"messages":[],"result":[]}'
plan_json --bootstrap
expect "existing account (all created), no connector, --bootstrap -> strict, exit 1" eval '[ "$RC" = 1 ] && only_failed tunnel_connectors && has "\"actual\":\"fully set up\""'

SETUP="$REPO/scripts/cloudflare/setup.sh"
cf_reset
cf_fixture zones <<<'{"success":true,"errors":[],"result":[{"id":"z1","name":"example.com"}],"result_info":{"total_count":1}}'
run "$SETUP" --skip-ssm
expect "setup.sh, existing account with a zone -> refuses" eval '[ "$RC" != 0 ] && has "REFUSING to change the Cloudflare account" && has "FAIL  zones"'
expect "  ... before any write" no_writes
cf_reset
cf_fixture logpush__jobs <<<'{"success":true,"errors":[],"result":[{"id":1}]}'
run "$SETUP" --skip-ssm
expect "setup.sh, existing account with a Logpush job -> refuses before any write" eval '[ "$RC" != 0 ] && no_writes'
bootstrap_account
cf_fixture subscriptions <<<'{"success":true,"errors":[],"result":[{"rate_plan":{"id":"teams_standard"},"price":7}]}'
run "$SETUP" --skip-ssm
expect "setup.sh, fresh account on a paid plan -> refuses before any write" eval '[ "$RC" != 0 ] && no_writes && has "FAIL  subscriptions"'
bootstrap_account
run "$SETUP" --skip-ssm
expect "setup.sh, fresh account -> guard passes (bootstrap), then setup writes" eval 'has "PASS  account_state: bootstrap" && has "[1] tunnel warp-routing" && ! no_writes'
expect "  ... and the guard's GETs all came before the first write" eval '[ "$(grep -n -E "^curl .* -X (POST|PUT|PATCH)" "$ARGV_LOG" | head -1 | cut -d: -f1)" -gt "$(grep -n "logpush/jobs" "$ARGV_LOG" | tail -1 | cut -d: -f1)" ]'
cf_reset
run "$SETUP" --skip-ssm
expect "setup.sh, existing healthy account -> guard passes (strict), setup runs to the end" eval '[ "$RC" = 0 ] && has "PASS  account_state: fully set up" && has "cloudflare setup: all steps ok"'

echo "onprem.sh preflight"
ONPREM="$REPO/scripts/onprem.sh"
cf_reset; rm -f "$CAPTURE/DOCKER_CALLED"
cf_fixture cfd_tunnel__tun-test__connections <<<'{"success":true,"errors":[],"messages":[],"result":[]}'
run "$ONPREM" preflight
expect "preflight before start (no connector yet) -> exit 0" eval '[ "$RC" = 0 ] && has "preflight ok: Cloudflare account within the Free plan"'
cf_fixture zones <<<'{"success":true,"errors":[],"result":[{"id":"z1"}],"result_info":{"total_count":1}}'
run "$ONPREM" preflight
expect "preflight with a zone -> refuses" eval '[ "$RC" = 1 ] && has "REFUSING to start: the Cloudflare account failed the Free-plan check"'
run "$ONPREM" up
expect "up with a zone -> refuses before touching Docker" eval '[ "$RC" != 0 ] && docker_not_called'

echo "installed harness copy (<state>/tools/cloudflare)"
cf_reset
MAIN="$T/main-checkout"; mkdir -p "$MAIN"; cp "$ENV_FILE" "$MAIN/.env"
run "$REPO/scripts/cloudflare/install-tools.sh" --state "$T/state" --main-checkout "$MAIN"
TOOLS="$T/state/tools/cloudflare"
expect "install-tools.sh -> exit 0 and the five files" eval '[ "$RC" = 0 ] && for f in status.sh lib.sh env.sh MAIN_CHECKOUT MANIFEST; do [ -f "$TOOLS/$f" ] || exit 1; done'
expect "  ... MAIN_CHECKOUT names the main checkout; the copies match the repo" eval '[ "$(cat "$TOOLS/MAIN_CHECKOUT")" = "$MAIN" ] && cmp -s "$TOOLS/status.sh" "$STATUS" && cmp -s "$TOOLS/env.sh" "$REPO/scripts/lib/env.sh"'
: >"$CAPTURE/curl-headers"; : >"$ARGV_LOG"
(cd / && env -u ENV_FILE -u SQLLB_REPO_ROOT PATH="$SHIMS:$PATH" "$TOOLS/status.sh" plan --json >"$T/installed.out" 2>"$T/installed.err"); RC=$?
OUT="$(cat "$T/installed.out")"
expect "installed status.sh plan --json from / -> exit 0, one JSON object" eval '[ "$RC" = 0 ] && one_json && shape_ok'
expect "  ... it loaded the main checkout's .env (its API token reached curl)" grep -qxF -- "Authorization: Bearer $S_API" "$CAPTURE/curl-headers"
expect_argv_clean "  ... with no secret on any argv"

finish
