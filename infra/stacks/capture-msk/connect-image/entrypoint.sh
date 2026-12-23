#!/bin/bash
# Container entrypoint: one Kafka Connect worker (distributed mode) running one connector.
#
# Environment (set by the ECS task definition; no secret values except the ones
# ECS injects from Secrets Manager, which connector configs reference as ${env:NAME}):
#   WORKER_PROPERTIES   full connect-distributed.properties text (bootstrap, group.id,
#                       internal topics, converters, IAM client settings, ...)
#   CONNECTOR_NAME      connector to (re)register
#   CONNECTOR_CONFIG    connector config JSON object (PUT /connectors/<name>/config)
#
# It starts the worker, registers the connector (PUT is create-or-update, so a task
# restart is idempotent), then every STATUS_INTERVAL_S logs one line
#   SQLLB_STATUS {"connector":..., "tasks":[...]}
# (read by control.sh through CloudWatch Logs; the REST port is not reachable from
# outside the task) and restarts FAILED tasks with a backoff, the way MSK Connect would.
set -euo pipefail

: "${WORKER_PROPERTIES:?}" "${CONNECTOR_NAME:?}" "${CONNECTOR_CONFIG:?}"
PORT="${CONNECT_REST_PORT:-8083}"
STATUS_INTERVAL_S="${STATUS_INTERVAL_S:-10}"
RESTART_BACKOFF_S="${RESTART_BACKOFF_S:-30}"
REST="http://127.0.0.1:$PORT"
WORK="$(mktemp -d)"

printf '%s\n' "$WORKER_PROPERTIES" >"$WORK/worker.properties"
printf '%s\n' "$CONNECTOR_CONFIG" | jq -e 'type == "object"' >/dev/null
printf '%s\n' "$CONNECTOR_CONFIG" >"$WORK/connector.json"

log() { printf '%s sqllb-connect: %s\n' "$(date -u +%FT%TZ)" "$*"; }

/opt/kafka/bin/connect-distributed.sh "$WORK/worker.properties" &
pid=$!
# Graceful stop (ECS sends SIGTERM): the worker commits offsets and stops tasks.
trap 'log "SIGTERM: stopping worker"; kill -TERM "$pid" 2>/dev/null || true; wait "$pid"; exit 0' TERM INT

until curl -sf "$REST/" >/dev/null; do
  kill -0 "$pid" 2>/dev/null || { log "worker exited during startup"; wait "$pid"; exit 1; }
  sleep 2
done
log "worker REST up: $(curl -sf "$REST/" | jq -c '{version, commit}')"

for i in $(seq 1 30); do
  code="$(curl -s -o "$WORK/put.out" -w '%{http_code}' -X PUT -H 'Content-Type: application/json' \
    --data @"$WORK/connector.json" "$REST/connectors/$CONNECTOR_NAME/config" || echo 000)"
  case "$code" in
    200|201) log "connector $CONNECTOR_NAME registered (HTTP $code)"; break ;;
    *) log "register attempt $i: HTTP $code $(head -c 300 "$WORK/put.out")"; sleep 5 ;;
  esac
done

last="" last_print=0 last_restart=0
while kill -0 "$pid" 2>/dev/null; do
  st="$(curl -sf "$REST/connectors/$CONNECTOR_NAME/status" 2>/dev/null \
    | jq -c '{connector: .connector.state, worker: .connector.worker_id, tasks: [.tasks[] | {id, state, trace: (.trace // "" | .[0:400])}]}' 2>/dev/null || echo '{"connector":"UNKNOWN"}')"
  now=$(date +%s)
  if [ "$st" != "$last" ] || [ $((now - last_print)) -ge 60 ]; then
    printf 'SQLLB_STATUS %s\n' "$st"
    last="$st" last_print=$now
  fi
  if jq -e '.connector == "FAILED" or any(.tasks[]?; .state == "FAILED")' >/dev/null 2>&1 <<<"$st" \
    && [ $((now - last_restart)) -ge "$RESTART_BACKOFF_S" ]; then
    printf 'SQLLB_RESTART %s\n' "$st"
    curl -s -X POST "$REST/connectors/$CONNECTOR_NAME/restart?includeTasks=true&onlyFailed=true" >/dev/null || true
    last_restart=$now
  fi
  sleep "$STATUS_INTERVAL_S" &
  wait $! || true
done
wait "$pid"
