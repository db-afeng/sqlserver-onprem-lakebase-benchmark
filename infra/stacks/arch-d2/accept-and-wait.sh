#!/usr/bin/env bash
# Bring an NCC private endpoint rule to ESTABLISHED (idempotent):
#   1. wait for Databricks to create the interface endpoint (rule.vpc_endpoint_id
#      is empty while connection_state is CREATING),
#   2. accept it on the shared endpoint service if it is pendingAcceptance
#      (aws ec2 accept-vpc-endpoint-connections),
#   3. wait for connection_state ESTABLISHED.
# Called by terraform_data.pe_established. Env: NCC_ID, RULE_ID,
# ENDPOINT_SERVICE_ID, ACCOUNT_PROFILE, AWS_PROFILE_BENCH, AWS_REGION_BENCH, TIMEOUT_S.
# By hand: NCC_ID=... RULE_ID=... ENDPOINT_SERVICE_ID=vpce-svc-... ./accept-and-wait.sh
set -euo pipefail

: "${NCC_ID:?}" "${RULE_ID:?}" "${ENDPOINT_SERVICE_ID:?}"
ACCOUNT_PROFILE="${ACCOUNT_PROFILE:-fe-aws-account}"
AWS_PROFILE_BENCH="${AWS_PROFILE_BENCH:-aws-sandbox-field-eng_databricks-sandbox-admin}"
AWS_REGION_BENCH="${AWS_REGION_BENCH:-us-west-2}"
TIMEOUT_S="${TIMEOUT_S:-1800}"
# A session-level DATABRICKS_WORKSPACE_ID would override the profile.
unset DATABRICKS_WORKSPACE_ID

log() { printf '[pe] %s %s\n' "$(date -u +%H:%M:%SZ)" "$*" >&2; }
deadline=$(($(date +%s) + TIMEOUT_S))
check_deadline() {
  if [ "$(date +%s)" -ge "$deadline" ]; then log "timed out after ${TIMEOUT_S}s: $1"; exit 1; fi
}
rule() {
  databricks account network-connectivity get-private-endpoint-rule "$NCC_ID" "$RULE_ID" \
    --profile "$ACCOUNT_PROFILE" -o json
}
aws_ec2() { aws --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" ec2 "$@"; }

# 1. interface endpoint id
vpce=""
while :; do
  r="$(rule)"
  vpce="$(jq -r '.vpc_endpoint_id // ""' <<<"$r")"
  state="$(jq -r '.connection_state // "UNKNOWN"' <<<"$r")"
  [ -n "$vpce" ] && break
  log "rule $RULE_ID: $state, waiting for vpc_endpoint_id"
  check_deadline "no vpc_endpoint_id"
  sleep 15
done
log "rule $RULE_ID: $state, endpoint $vpce"

# 2. accept on the endpoint service (only while pendingAcceptance)
while :; do
  aws_state="$(aws_ec2 describe-vpc-endpoint-connections \
    --filters "Name=service-id,Values=$ENDPOINT_SERVICE_ID" "Name=vpc-endpoint-id,Values=$vpce" \
    --query 'VpcEndpointConnections[0].VpcEndpointState' --output text)"
  case "$aws_state" in
    pendingAcceptance)
      log "accepting $vpce on $ENDPOINT_SERVICE_ID"
      aws_ec2 accept-vpc-endpoint-connections --service-id "$ENDPOINT_SERVICE_ID" \
        --vpc-endpoint-ids "$vpce" --query 'Unsuccessful' --output json >&2
      ;;
    available | pending) log "aws connection $vpce: $aws_state"; break ;;
    rejected | failed | expired | deleted | deleting) log "aws connection $vpce: terminal $aws_state"; exit 1 ;;
    *) log "aws connection $vpce: ${aws_state:-not visible yet}" ;;
  esac
  check_deadline "acceptance"
  sleep 10
done

# 3. ESTABLISHED on the Databricks side
while :; do
  state="$(rule | jq -r '.connection_state // "UNKNOWN"')"
  log "rule $RULE_ID: $state"
  case "$state" in
    ESTABLISHED) exit 0 ;;
    REJECTED | DISCONNECTED | EXPIRED) log "terminal state $state"; exit 1 ;;
  esac
  check_deadline "not ESTABLISHED"
  sleep 20
done
