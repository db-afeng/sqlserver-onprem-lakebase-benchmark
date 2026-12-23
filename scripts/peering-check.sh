#!/usr/bin/env bash
# Verify the benchmark VPC <-> Databricks workspace VPC peering (D3/D4) and,
# with --fix, re-add the workspace-side route if something removed it.
#   scripts/peering-check.sh          # exit 0 if peering active and both routes present
#   scripts/peering-check.sh --fix    # re-create a missing 10.20.0.0/16 -> pcx route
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
b="$(route_state "$BENCH_RT" "$WS_CIDR")"; echo "bench $BENCH_RT: $WS_CIDR -> $b"
[ "$b" = "$PCX active" ] || ok=0
w="$(route_state "$WS_RT" "$BENCH_CIDR")"; echo "workspace $WS_RT: $BENCH_CIDR -> $w"
if [ "$w" != "$PCX active" ] && [ "$FIX" = 1 ] && [ "$w" = missing ]; then
  aws ec2 create-route "${A[@]}" --route-table-id "$WS_RT" --destination-cidr-block "$BENCH_CIDR" \
    --vpc-peering-connection-id "$PCX" >/dev/null
  w="$(route_state "$WS_RT" "$BENCH_CIDR")"; echo "re-added: $BENCH_CIDR -> $w"
fi
[ "$w" = "$PCX active" ] || ok=0
if [ "$ok" = 1 ]; then echo "peering: OK"; else echo "peering: NOT OK" >&2; exit 1; fi
