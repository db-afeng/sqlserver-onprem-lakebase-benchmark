#!/usr/bin/env bash
# Verify the benchmark VPC <-> Databricks workspace VPC peering (D3/D4) and,
# with --fix, repair either peering route if something removed or broke it.
#   scripts/peering-check.sh          # exit 0 if peering active and both routes -> pcx, active
#   scripts/peering-check.sh --fix    # create a missing route, or repoint one whose target is
#                                     # wrong or not active (e.g. blackhole) at the peering
# --fix only touches routes while the peering itself is active; a deleted or
# pending peering needs `terraform apply` in infra/aws.
# The workspace route table (rtb-03e5b17d602f1e47e) belongs to another
# Terraform stack (lakebase-sqlserver), whose next apply may strip routes it
# doesn't know about (docs/01 §5 item 5). `terraform apply` in infra/aws also
# restores it.
set -euo pipefail
# shellcheck source=lib/env.sh
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/env.sh"
A=(--profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH")
OUTS="$SQLLB_STATE_DIR/outputs/shared-network.json"
FIX=0; [ "${1:-}" = "--fix" ] && FIX=1

PCX="$(jq -r '.workspace_peering_id.value // empty' "$OUTS")"
BENCH_RT="$(jq -r '.private_route_table_id.value' "$OUTS")"
WS_RT="${WORKSPACE_ROUTE_TABLE_ID:-rtb-03e5b17d602f1e47e}"
BENCH_CIDR=10.20.0.0/16; WS_CIDR=10.28.0.0/16
[ -n "$PCX" ] || { echo "no workspace_peering_id in $OUTS (enable_workspace_peering=false?)" >&2; exit 1; }

ok=1
st="$(aws ec2 describe-vpc-peering-connections "${A[@]}" --vpc-peering-connection-ids "$PCX" \
  --query 'VpcPeeringConnections[0].Status.Code' --output text)"
echo "peering $PCX: $st"; [ "$st" = active ] || ok=0

# route_state RT CIDR -> "<target> <state>" or "missing"
route_state() {
  aws ec2 describe-route-tables "${A[@]}" --route-table-ids "$1" --output json \
    | jq -r --arg c "$2" '[.RouteTables[0].Routes[] | select(.DestinationCidrBlock == $c)][0]
        | if . == null then "missing" else "\(.VpcPeeringConnectionId // .GatewayId // .NatGatewayId // "?") \(.State)" end'
}

# check_route LABEL RT CIDR -> prints the route; with --fix (and an active
# peering) creates it if missing or repoints it if its target/state is wrong.
# Returns 0 only if the route ends up as "<pcx> active".
check_route() {
  local label="$1" rt="$2" cidr="$3" cur
  cur="$(route_state "$rt" "$cidr")"
  echo "$label $rt: $cidr -> $cur"
  [ "$cur" = "$PCX active" ] && return 0
  [ "$FIX" = 1 ] || return 1
  if [ "$st" != active ]; then
    echo "  not fixing: peering $PCX is $st (run terraform apply in infra/aws)"
    return 1
  fi
  if [ "$cur" = missing ]; then
    aws ec2 create-route "${A[@]}" --route-table-id "$rt" --destination-cidr-block "$cidr" \
      --vpc-peering-connection-id "$PCX" >/dev/null
    echo "  re-added"
  else
    aws ec2 replace-route "${A[@]}" --route-table-id "$rt" --destination-cidr-block "$cidr" \
      --vpc-peering-connection-id "$PCX" >/dev/null
    echo "  repointed (was: $cur)"
  fi
  cur="$(route_state "$rt" "$cidr")"
  echo "$label $rt: $cidr -> $cur"
  [ "$cur" = "$PCX active" ]
}
check_route bench "$BENCH_RT" "$WS_CIDR" || ok=0
check_route workspace "$WS_RT" "$BENCH_CIDR" || ok=0
if [ "$ok" = 1 ]; then echo "peering: OK"; else echo "peering: NOT OK" >&2; exit 1; fi
