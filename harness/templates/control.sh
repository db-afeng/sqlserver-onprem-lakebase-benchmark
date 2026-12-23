#!/usr/bin/env bash
# control.sh template for an architecture task. Install as <state>/archs/<ARCH>/control.sh (chmod +x)
# and commit a copy to the arch's PR. The harness calls it as:
#   control.sh start    bring the whole pipeline up and return only when it is applying changes
#   control.sh stop     stop everything that costs money or reads the source; idempotent
#   control.sh status   print a one-line state; exit 0 if running, 3 if stopped, 1 on error
#   control.sh outage-start / outage-end   (optional) cut / restore only the apply path for profile 6;
#                       point control.outage_start/outage_end at these in harness.yaml if you implement them
#   control.sh schema-change   (optional) manual steps after ALTER TABLE (e.g. a new CDC capture instance)
# Environment provided by the harness: SQLLB_ARCH, SQLLB_STATE_DIR, SQLLB_RUN_ID.
# Rules: never print secrets; load .env with a parser; always pass --profile / --region explicitly.
set -euo pipefail

ARCH="${SQLLB_ARCH:-XX}"
AWS_PROFILE_ARGS=(--profile aws-sandbox-field-eng_databricks-sandbox-admin --region us-west-2)
DBX_PROFILE_ARGS=(--profile sqlserver-lakebase)
log() { printf '%s control.sh %s: %s\n' "$(date -u +%FT%TZ)" "$ARCH" "$*" >&2; }

start() {
  log "start"
  # e.g. aws ecs update-service "${AWS_PROFILE_ARGS[@]}" --cluster sqllb-bench --service <svc> --desired-count 1
  #      aws ecs wait services-stable "${AWS_PROFILE_ARGS[@]}" --cluster sqllb-bench --services <svc>
  # e.g. databricks pipelines start-update <pipeline-id> "${DBX_PROFILE_ARGS[@]}"
  :
}

stop() {
  log "stop"
  # e.g. aws ecs update-service "${AWS_PROFILE_ARGS[@]}" --cluster sqllb-bench --service <svc> --desired-count 0
  # e.g. databricks pipelines stop <pipeline-id> "${DBX_PROFILE_ARGS[@]}"
  :
}

status() {
  # print one line, e.g. "running desired=1 running=1"; exit 0 running / 3 stopped
  echo "unknown (template)"
}

outage_start() { stop; }
outage_end() { start; }
schema_change() { log "no manual schema-change steps"; }

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  outage-start) outage_start ;;
  outage-end) outage_end ;;
  schema-change) schema_change ;;
  *) echo "usage: $0 {start|stop|status|outage-start|outage-end|schema-change}" >&2; exit 64 ;;
esac
