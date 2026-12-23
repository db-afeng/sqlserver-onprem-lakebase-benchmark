#!/usr/bin/env bash
# shellcheck disable=SC2016 # eval assertions are single-quoted on purpose: they expand when evaluated
# scripts/peering-check.sh: read-only by default; --fix creates a missing route
# and repoints one whose target is wrong or not active, but only while the
# peering itself is active. Hermetic: fake aws with stateful route tables.
# shellcheck source=lib.sh
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

CHECK="$REPO/scripts/peering-check.sh"
export WORKSPACE_ROUTE_TABLE_ID=rtb-ws
jq -n '{workspace_peering_id: {value: "pcx-test"}, private_route_table_id: {value: "rtb-bench"}}' \
  >"$SQLLB_STATE_DIR/outputs/shared-network.json"

# setup BENCH_ROUTE WS_ROUTE -> each is "missing" or "<target> <state>" for the peering CIDR
setup() {
  local rt cidr spec
  for rt in rtb-bench rtb-ws; do
    if [ "$rt" = rtb-bench ]; then cidr=10.28.0.0/16; spec="$1"; else cidr=10.20.0.0/16; spec="$2"; fi
    jq -n --arg c "$cidr" --arg spec "$spec" '{RouteTables: [{Routes: ([{DestinationCidrBlock: "0.0.0.0/0", NatGatewayId: "nat-1", State: "active"}]
      + (if $spec == "missing" then [] else [($spec | split(" ")) as $s
           | {DestinationCidrBlock: $c, VpcPeeringConnectionId: $s[0], State: $s[1]}] end))}]}' >"$FAKE_RT_DIR/$rt.json"
  done
  : >"$CAPTURE/route-mutations"
}
mutations() { cat "$CAPTURE/route-mutations"; }
no_mutations() { [ ! -s "$CAPTURE/route-mutations" ]; }

setup "pcx-test active" "pcx-test active"
run "$CHECK"
expect "healthy -> exit 0, nothing changed" eval '[ "$RC" = 0 ] && no_mutations'

setup "pcx-test active" missing
run "$CHECK"
expect "workspace route missing, no --fix -> exit 1, nothing changed" eval '[ "$RC" = 1 ] && no_mutations'

setup "pcx-test active" missing
run "$CHECK" --fix
expect "--fix: missing workspace route -> create-route, exit 0" eval \
  '[ "$RC" = 0 ] && [ "$(mutations)" = "create-route rtb-ws 10.20.0.0/16 pcx-test" ]'

setup "pcx-test active" "pcx-test blackhole"
run "$CHECK" --fix
expect "--fix: blackhole workspace route -> replace-route, exit 0" eval \
  '[ "$RC" = 0 ] && [ "$(mutations)" = "replace-route rtb-ws 10.20.0.0/16 pcx-test" ] && has "repointed (was: pcx-test blackhole)"'

setup "pcx-test active" "pcx-old active"
run "$CHECK" --fix
expect "--fix: workspace route to the wrong peering -> replace-route, exit 0" eval \
  '[ "$RC" = 0 ] && [ "$(mutations)" = "replace-route rtb-ws 10.20.0.0/16 pcx-test" ]'

setup missing "pcx-test active"
run "$CHECK" --fix
expect "--fix: missing bench route -> create-route on the bench table" eval \
  '[ "$RC" = 0 ] && [ "$(mutations)" = "create-route rtb-bench 10.28.0.0/16 pcx-test" ]'

setup "pcx-test active" missing
FAKE_PCX_STATUS=deleted run "$CHECK" --fix
expect "--fix with the peering deleted -> exit 1, no route touched" eval \
  '[ "$RC" = 1 ] && no_mutations && has "not fixing: peering pcx-test is deleted"'

finish
