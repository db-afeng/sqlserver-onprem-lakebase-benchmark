#!/usr/bin/env bash
# End-to-end path check: AWS -> Mesh relay -> Cloudflare -> tunnel onprem-sqlserver
# -> cloudflared -> SQL Server 172.28.0.10:1433, as bench_reader.
#
#   scripts/e2e/path-check.sh [--samples N] [--relay-only] [--keep-host] [--out FILE]
#
# 1. Relay (SSM send-command): warp-cli status, MSS clamp, SELECT 1 + RTT.
# 2. Private subnet: launches a short-lived tagged EC2 (t3.small, no public IP,
#    own IAM role + SG), runs SELECT 1 + N RTT samples, then deletes all of it
#    (unless --keep-host). Run IDs/resources are tagged project=sqllb-bench.
# 3. NLB target group health for 172.28.0.10.
# Writes <state>/outputs/rtt-baseline.json (other agents treat a non-null rtt_ms
# there as the go-signal), or --out FILE for diagnostics. The login's password is read on each
# host from Secrets Manager (sqllb-bench/sqlserver/bench-reader) and piped into
# sqlping.py; it never appears in SSM command parameters, argv or output.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/env.sh
. "$HERE/../lib/env.sh"

SAMPLES=200; RELAY_ONLY=0; KEEP=0; OUT="$SQLLB_STATE_DIR/outputs/rtt-baseline.json"
while [ $# -gt 0 ]; do
  case "$1" in
    --samples) SAMPLES="$2"; shift 2 ;;
    --relay-only) RELAY_ONLY=1; shift ;;
    --keep-host) KEEP=1; shift ;;
    --out) OUT="$2"; shift 2 ;;
    *) echo "unknown arg $1" >&2; exit 1 ;;
  esac
done

OUTS="$SQLLB_STATE_DIR/outputs/shared-network.json"
[ -f "$OUTS" ] || { echo "missing $OUTS (terraform output -json)" >&2; exit 1; }
RELAY="$(jq -r '.mesh_instance_id.value' "$OUTS")"
VPC="$(jq -r '.vpc_id.value' "$OUTS")"
SUBNET="$(jq -r '.private_subnet_ids.value[0]' "$OUTS")"
SECRET_ID="sqllb-bench/sqlserver/bench-reader"
A=(--profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH")
PROBE_NAME="sqllb-bench-e2e-probe"
log() { printf '[path-check] %s\n' "$*" >&2; }

SQLPING_B64="$(base64 <"$HERE/sqlping.py" | tr -d '\n')"
# POSIX sh (AWS-RunShellScript uses sh). Installs the MS ODBC driver + pyodbc once.
# shellcheck disable=SC2016 # expands on the remote host, not here
INSTALL='set -e
export DEBIAN_FRONTEND=noninteractive
if ! python3 -c "import pyodbc" 2>/dev/null || ! odbcinst -q -d -n "ODBC Driver 18 for SQL Server" >/dev/null 2>&1; then
  curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | gpg --yes --dearmor -o /usr/share/keyrings/microsoft-prod.gpg
  curl -fsSL "https://packages.microsoft.com/config/ubuntu/$(. /etc/os-release && echo $VERSION_ID)/prod.list" -o /etc/apt/sources.list.d/mssql-release.list
  apt-get update -qq >/dev/null
  ACCEPT_EULA=Y apt-get install -y -qq msodbcsql18 unixodbc python3-pyodbc >/dev/null
fi
command -v aws >/dev/null 2>&1 || [ -x /snap/bin/aws ] || snap install aws-cli --classic >/dev/null'
PING="echo $SQLPING_B64 | base64 -d > /tmp/sqlping.py
AWSCLI=\$(command -v aws || echo /snap/bin/aws)
\$AWSCLI secretsmanager get-secret-value --region $AWS_REGION_BENCH --secret-id $SECRET_ID --query SecretString --output text \\
  | python3 /tmp/sqlping.py --samples $SAMPLES"

# ssm_run INSTANCE COMMENT TIMEOUT_S SCRIPT -> prints stdout; non-zero if the command failed
ssm_run() {
  local inst="$1" comment="$2" timeout="$3" script="$4" cid st _
  cid="$(jq -nc --arg i "$inst" --arg c "$comment" --arg s "$script" --argjson t "$timeout" \
    '{InstanceIds: [$i], DocumentName: "AWS-RunShellScript", Comment: $c, TimeoutSeconds: $t,
      Parameters: {commands: [$s], executionTimeout: [($t | tostring)]}}' \
    | aws_json ssm send-command --query Command.CommandId --output text)"
  for _ in $(seq 1 $((timeout / 3 + 20))); do
    sleep 3
    st="$(aws ssm get-command-invocation "${A[@]}" --command-id "$cid" --instance-id "$inst" --query Status --output text 2>/dev/null || echo Pending)"
    case "$st" in Pending|InProgress|Delayed) continue ;; esac
    break
  done
  aws ssm get-command-invocation "${A[@]}" --command-id "$cid" --instance-id "$inst" --query StandardOutputContent --output text
  if [ "$st" != "Success" ]; then
    log "command on $inst ended $st:"
    aws ssm get-command-invocation "${A[@]}" --command-id "$cid" --instance-id "$inst" --query StandardErrorContent --output text | tail -5 >&2
    return 1
  fi
}

wait_ssm_online() {
  local inst="$1" _
  for _ in $(seq 1 60); do
    [ "$(aws ssm describe-instance-information "${A[@]}" --filters "Key=InstanceIds,Values=$inst" \
      --query 'InstanceInformationList[0].PingStatus' --output text 2>/dev/null)" = "Online" ] && return 0
    sleep 10
  done
  return 1
}

# ------------------------------------------------------------------ relay ---
log "relay $RELAY: warp status, MSS clamp, SELECT 1 x $SAMPLES"
relay_diag="$(ssm_run "$RELAY" "sqllb-bench path-check relay diag" 60 \
  'warp-cli --accept-tos status 2>&1 | head -3; iptables -t mangle -S FORWARD | grep -c "TCPMSS --set-mss 1240"; ip -br link | grep -i -E "warp|cloudflare" || true' || true)"
relay_json="null"
if out="$(ssm_run "$RELAY" "sqllb-bench path-check relay sqlping" 900 "$INSTALL
$PING")"; then
  relay_json="$(printf '%s\n' "$out" | tail -1)"
  log "relay: $(jq -c '{select1: .select1.result, login: .select1.login_name, rtt: .select1_rtt_ms}' <<<"$relay_json")"
else
  log "relay SELECT 1 failed: $(printf '%s' "$out" | tail -3)"
fi

# --------------------------------------------------------- private subnet ---
private_json="null"; host_meta="null"
cleanup() {
  [ "$KEEP" = 1 ] && { log "--keep-host: leaving $PROBE_NAME resources in place"; return; }
  log "cleanup: removing $PROBE_NAME resources"
  local ids sg
  ids="$(aws ec2 describe-instances "${A[@]}" --filters "Name=tag:Name,Values=$PROBE_NAME" \
    "Name=instance-state-name,Values=pending,running,stopping,stopped" --query 'Reservations[].Instances[].InstanceId' --output text)"
  if [ -n "$ids" ]; then
    # shellcheck disable=SC2086
    aws ec2 terminate-instances "${A[@]}" --instance-ids $ids >/dev/null
    # shellcheck disable=SC2086
    aws ec2 wait instance-terminated "${A[@]}" --instance-ids $ids
  fi
  sg="$(aws ec2 describe-security-groups "${A[@]}" --filters "Name=group-name,Values=$PROBE_NAME" "Name=vpc-id,Values=$VPC" \
    --query 'SecurityGroups[0].GroupId' --output text 2>/dev/null || true)"
  [ -n "$sg" ] && [ "$sg" != "None" ] && aws ec2 delete-security-group "${A[@]}" --group-id "$sg" >/dev/null || true
  aws iam remove-role-from-instance-profile --profile "$AWS_PROFILE_BENCH" --instance-profile-name "$PROBE_NAME" --role-name "$PROBE_NAME" 2>/dev/null || true
  aws iam delete-instance-profile --profile "$AWS_PROFILE_BENCH" --instance-profile-name "$PROBE_NAME" 2>/dev/null || true
  aws iam delete-role-policy --profile "$AWS_PROFILE_BENCH" --role-name "$PROBE_NAME" --policy-name read-bench-reader-secret 2>/dev/null || true
  aws iam detach-role-policy --profile "$AWS_PROFILE_BENCH" --role-name "$PROBE_NAME" \
    --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore 2>/dev/null || true
  aws iam delete-role --profile "$AWS_PROFILE_BENCH" --role-name "$PROBE_NAME" 2>/dev/null || true
  log "cleanup done"
}

if [ "$RELAY_ONLY" = 0 ]; then
  trap cleanup EXIT
  acct="$(aws sts get-caller-identity "${A[@]}" --query Account --output text)"
  # IAM tags: only "Owner". IAM tag keys are case-insensitive, so adding "owner"
  # as well fails with InvalidInput "Duplicate tag keys found" (the same reason
  # infra/aws tags IAM resources through the aws.iam provider alias). In IAM,
  # "Owner" also answers for the contract's "owner". EC2/SG tags carry both.
  TAGS='Key=project,Value=sqllb-bench Key=Owner,Value=alex.feng@databricks.com Key=architecture,Value=shared Key=managed_by,Value=script Key=purpose,Value=e2e-path-check'
  log "creating IAM role/profile $PROBE_NAME"
  if ! aws iam get-role --profile "$AWS_PROFILE_BENCH" --role-name "$PROBE_NAME" >/dev/null 2>&1; then
    # shellcheck disable=SC2086
    aws iam create-role --profile "$AWS_PROFILE_BENCH" --role-name "$PROBE_NAME" --tags $TAGS \
      --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}' >/dev/null
  fi
  aws iam attach-role-policy --profile "$AWS_PROFILE_BENCH" --role-name "$PROBE_NAME" --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore
  aws iam put-role-policy --profile "$AWS_PROFILE_BENCH" --role-name "$PROBE_NAME" --policy-name read-bench-reader-secret \
    --policy-document "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"secretsmanager:GetSecretValue\",\"Resource\":\"arn:aws:secretsmanager:$AWS_REGION_BENCH:$acct:secret:$SECRET_ID-*\"}]}"
  if ! aws iam get-instance-profile --profile "$AWS_PROFILE_BENCH" --instance-profile-name "$PROBE_NAME" >/dev/null 2>&1; then
    # shellcheck disable=SC2086
    aws iam create-instance-profile --profile "$AWS_PROFILE_BENCH" --instance-profile-name "$PROBE_NAME" --tags $TAGS >/dev/null
    aws iam add-role-to-instance-profile --profile "$AWS_PROFILE_BENCH" --instance-profile-name "$PROBE_NAME" --role-name "$PROBE_NAME"
    sleep 15 # IAM propagation before EC2 can use the profile
  fi
  sg="$(aws ec2 describe-security-groups "${A[@]}" --filters "Name=group-name,Values=$PROBE_NAME" "Name=vpc-id,Values=$VPC" \
    --query 'SecurityGroups[0].GroupId' --output text 2>/dev/null || true)"
  if [ -z "$sg" ] || [ "$sg" = "None" ]; then
    sg="$(aws ec2 create-security-group "${A[@]}" --group-name "$PROBE_NAME" --vpc-id "$VPC" \
      --description "sqllb-bench short-lived e2e probe host (egress only)" \
      --tag-specifications "ResourceType=security-group,Tags=[{Key=Name,Value=$PROBE_NAME},{Key=project,Value=sqllb-bench},{Key=owner,Value=alex.feng@databricks.com},{Key=Owner,Value=alex.feng@databricks.com},{Key=architecture,Value=shared},{Key=managed_by,Value=script}]" \
      --query GroupId --output text)"
  fi
  ami="$(aws ssm get-parameter "${A[@]}" --name /aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id --query Parameter.Value --output text)"
  log "launching $PROBE_NAME in $SUBNET (private, no public IP)"
  ec2tags="[{Key=Name,Value=$PROBE_NAME},{Key=project,Value=sqllb-bench},{Key=owner,Value=alex.feng@databricks.com},{Key=Owner,Value=alex.feng@databricks.com},{Key=architecture,Value=shared},{Key=managed_by,Value=script},{Key=purpose,Value=e2e-path-check}]"
  for attempt in 1 2 3; do
    if inst="$(aws ec2 run-instances "${A[@]}" --image-id "$ami" --instance-type t3.small --subnet-id "$SUBNET" \
        --security-group-ids "$sg" --iam-instance-profile "Name=$PROBE_NAME" --no-associate-public-ip-address \
        --metadata-options HttpTokens=required \
        --block-device-mappings 'DeviceName=/dev/sda1,Ebs={VolumeSize=10,VolumeType=gp3,Encrypted=true}' \
        --tag-specifications "ResourceType=instance,Tags=$ec2tags" "ResourceType=volume,Tags=$ec2tags" \
        --query 'Instances[0].InstanceId' --output text 2>/dev/null)"; then break; fi
    log "run-instances failed (attempt $attempt; IAM propagation?), retrying"; sleep 15
  done
  [ -n "${inst:-}" ] || { log "could not launch probe host"; exit 1; }
  aws ec2 wait instance-running "${A[@]}" --instance-ids "$inst"
  host_meta="$(aws ec2 describe-instances "${A[@]}" --instance-ids "$inst" \
    --query 'Reservations[0].Instances[0].{instance_id:InstanceId,instance_type:InstanceType,private_ip:PrivateIpAddress,subnet:SubnetId,az:Placement.AvailabilityZone}' --output json)"
  log "probe host $inst up; waiting for SSM"
  wait_ssm_online "$inst" || { log "probe host never came online in SSM"; exit 1; }
  if out="$(ssm_run "$inst" "sqllb-bench path-check private sqlping" 1200 "$INSTALL
$PING")"; then
    private_json="$(printf '%s\n' "$out" | tail -1)"
    log "private: $(jq -c '{select1: .select1.result, login: .select1.login_name, rtt: .select1_rtt_ms}' <<<"$private_json")"
  else
    log "private-subnet SELECT 1 failed: $(printf '%s' "$out" | tail -3)"
  fi
fi

# -------------------------------------------------------------- NLB target ---
tg="$(aws elbv2 describe-target-groups "${A[@]}" --names sqllb-bench-sqlserver --query 'TargetGroups[0].TargetGroupArn' --output text)"
nlb="$(aws elbv2 describe-target-health "${A[@]}" --target-group-arn "$tg" --output json \
  | jq -c '[.TargetHealthDescriptions[] | {target: .Target.Id, port: .Target.Port, az: .Target.AvailabilityZone, state: .TargetHealth.State, reason: .TargetHealth.Reason}]')"
log "NLB target health: $nlb"

# Never put a failed or partial result in the go-signal file other agents poll.
if [ "$OUT" = "$SQLLB_STATE_DIR/outputs/rtt-baseline.json" ] && [ "$private_json" = "null" ]; then
  OUT="$SQLLB_STATE_DIR/outputs/rtt-baseline.failed.json"
  log "private-subnet check did not succeed; writing $OUT instead of rtt-baseline.json"
fi
jq -n --arg ts "$(date -u +%FT%TZ)" --argjson samples "$SAMPLES" --argjson relay "$relay_json" \
  --argjson private "$private_json" --argjson host "$host_meta" --argjson nlb "$nlb" \
  --arg relay_id "$RELAY" --arg relay_diag "$relay_diag" '{
  measured_utc: $ts,
  status: (if $private != null then "ok" elif $relay != null then "relay-only" else "failed: SQL Server not reachable through the Mesh route" end),
  path: "AWS VPC 10.20.0.0/16 -> Mesh relay (Cloudflare Mesh, MASQUE) -> Cloudflare edge -> tunnel onprem-sqlserver (cloudflared http2, Mac/Australia) -> SQL Server 172.28.0.10:1433",
  method: "sqlping.py: one persistent TDS connection (ODBC Driver 18, TLS), SELECT 1 round trip timed client-side; 50 ms between samples",
  samples_requested: $samples,
  rtt_ms: ($private.select1_rtt_ms // null | if . then {p50, p95, p99} else null end),
  private_subnet_host: ((($host // {}) + {result: $private}) | if .result == null and (keys | length) == 1 then null else . end),
  mesh_relay: {instance_id: $relay_id, diag: $relay_diag, result: $relay},
  nlb_target_health: $nlb
}' >"$OUT"
log "wrote $OUT"
jq -c '{rtt_ms, relay_rtt: .mesh_relay.result.select1_rtt_ms, nlb_target_health}' "$OUT"
[ "$private_json" != "null" ] || [ "$RELAY_ONLY" = 1 ]
