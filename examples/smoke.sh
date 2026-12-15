#!/usr/bin/env bash
# End-to-end check of one example: builds and starts its Compose stack, drives
# a workflow run to completion through the example's HTTP API, then removes the
# stack and its volumes, whatever the outcome.
#
#   examples/smoke.sh <basic|human-approval|distributed>
#
# Needs Docker with Compose v2 and curl. Exits 0 only when the run completed.
# SMOKE_PORT (default 3900) is the host port the app is published on.
set -euo pipefail

readonly EXAMPLES=(basic human-approval distributed)
readonly RUN_TIMEOUT_SECONDS=180
readonly HEALTH_TIMEOUT_SECONDS=180

usage() {
  local IFS='|'
  echo "usage: $0 <${EXAMPLES[*]}>" >&2
  exit 2
}

[[ $# -eq 1 ]] || usage
example="$1"
[[ " ${EXAMPLES[*]} " == *" $example "* ]] || usage

examples_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
port="${SMOKE_PORT:-3900}"
base_url="http://127.0.0.1:${port}"
project="smoke-${example}"

# Invented secret, for this throwaway stack only.
export APPROVER_TOKEN="smoke-approver-secret"
export HOST_PORT="$port"

compose() {
  docker compose --project-name "$project" --file "$examples_dir/$example/compose.yml" "$@"
}

log() {
  printf '[smoke %s] %s\n' "$example" "$*" >&2
}

result="FAIL"
teardown() {
  local status=$?
  if [[ "$result" != "PASS" ]]; then
    log "last logs:"
    compose logs --no-color --tail 60 2>&1 || true
  fi
  compose down --volumes --remove-orphans >/dev/null 2>&1 || true
  echo "$result: $example"
  if [[ "$result" == "PASS" ]]; then exit 0; fi
  exit $((status == 0 ? 1 : status))
}
trap teardown EXIT
trap 'exit 130' INT TERM

fail() {
  log "error: $*"
  exit 1
}

# Prints the first string value of `field` in a JSON document.
json_field() {
  local field="$1"
  { grep -o "\"${field}\":\"[^\"]*\"" || true; } | head -n 1 | cut -d '"' -f 4
}

wait_healthy() {
  local deadline=$((SECONDS + HEALTH_TIMEOUT_SECONDS))
  until curl --silent --fail --max-time 5 "$base_url/api/health" >/dev/null; do
    ((SECONDS < deadline)) || fail "the app was not healthy after ${HEALTH_TIMEOUT_SECONDS}s"
    sleep 2
  done
  log "app healthy at $base_url"
}

post_json() {
  local path="$1" body="$2"
  shift 2
  curl --silent --show-error --max-time 30 --request POST "$base_url$path" \
    --header 'content-type: application/json' "$@" --data "$body"
}

start_run() {
  local path="$1" body="$2" response run_id
  response="$(post_json "$path" "$body")"
  run_id="$(json_field runId <<<"$response")"
  [[ -n "$run_id" ]] || fail "no runId in: $response"
  echo "$run_id"
}

# Polls a status URL until the run completes; fails on a terminal failure or the timeout.
wait_completed() {
  local url="$1" deadline=$((SECONDS + RUN_TIMEOUT_SECONDS)) response status
  while true; do
    response="$(curl --silent --max-time 10 "$url" || true)"
    status="$(json_field status <<<"$response")"
    case "$status" in
      completed)
        log "completed: $response"
        return 0
        ;;
      failed | cancelled) fail "run ended $status: $response" ;;
    esac
    ((SECONDS < deadline)) || fail "run not completed after ${RUN_TIMEOUT_SECONDS}s (last: $response)"
    sleep 2
  done
}

smoke_basic() {
  local run_id
  run_id="$(start_run /api/runs '{"orderId":"ord_1001"}')"
  log "started $run_id"
  wait_completed "$base_url/api/runs/$run_id"
}

smoke_human_approval() {
  local response run_id request_id code deadline auth="authorization: Bearer $APPROVER_TOKEN"
  response="$(post_json /api/approvals '{"orderId":"ord_3001","amount":1250}')"
  run_id="$(json_field runId <<<"$response")"
  request_id="$(json_field requestId <<<"$response")"
  [[ -n "$run_id" && -n "$request_id" ]] || fail "unexpected response: $response"
  log "started $run_id for request $request_id"

  deadline=$((SECONDS + RUN_TIMEOUT_SECONDS))
  until curl --silent --max-time 10 --header "$auth" "$base_url/api/approvals/$request_id" |
    grep -q '"pending":true'; do
    ((SECONDS < deadline)) || fail "the approval hook never appeared"
    sleep 1
  done
  log "approval pending"

  code="$(post_json "/.well-known/workflow/v1/webhook/approval%3A$request_id" '{"approved":true}' \
    --output /dev/null --write-out '%{http_code}')"
  [[ "$code" == "404" ]] || fail "the public webhook route answered HTTP $code for a createHook token, expected 404"
  log "public webhook route refused the hook (404)"

  code="$(post_json "/api/approvals/$request_id/decision" '{"approved":true}' \
    --header 'authorization: Bearer wrong-secret' --output /dev/null --write-out '%{http_code}')"
  [[ "$code" == "401" ]] || fail "a wrong approver token got HTTP $code, expected 401"
  log "wrong approver token refused (401)"

  code="$(post_json "/api/approvals/$request_id/decision" '{"approved":true,"approver":"Camille Vasseur"}' \
    --header "$auth" --output /dev/null --write-out '%{http_code}')"
  [[ "$code" == "200" ]] || fail "decision answered HTTP $code"
  log "decision sent"

  wait_completed "$base_url/api/runs/$run_id"
  curl --silent "$base_url/api/runs/$run_id" | grep -q '"approved":true,"approver":"Camille Vasseur"' ||
    fail "the recorded decision is not the one sent"
}

wait_service_healthy() {
  local service="$1" deadline=$((SECONDS + HEALTH_TIMEOUT_SECONDS))
  until [[ "$(compose ps --format '{{.Health}}' "$service")" == "healthy" ]]; do
    ((SECONDS < deadline)) || fail "$service was not healthy after ${HEALTH_TIMEOUT_SECONDS}s"
    sleep 2
  done
}

# Prints the first number value of `field` in a JSON document.
json_number() {
  local field="$1"
  { grep -o "\"${field}\":[0-9]*" || true; } | head -n 1 | cut -d ':' -f 2
}

# Several runs queue for the shop's one stock behind experimental_lock() at concurrency 1,
# on both workers: each must complete, and no two may hold the stock at once.
smoke_lock() {
  local run_ids=() run_id response holds=() previous_end=0 start end quantity body
  for quantity in 1 2 3 4; do
    body="$(printf '{"orderId":"ord_200%d","item":"desk lamp","quantity":%d}' "$quantity" "$quantity")"
    run_id="$(start_run /api/stock-reservations "$body")"
    run_ids+=("$run_id")
  done
  log "started ${#run_ids[@]} runs on the stock lock"
  for run_id in "${run_ids[@]}"; do
    wait_completed "$base_url/api/runs/$run_id"
    response="$(curl --silent "$base_url/api/runs/$run_id")"
    start="$(json_number start <<<"$response")"
    end="$(json_number end <<<"$response")"
    [[ -n "$start" && -n "$end" ]] || fail "no hold recorded in: $response"
    holds+=("$start $end $(json_field worker <<<"$response")")
  done
  while read -r start end worker; do
    ((start >= previous_end)) || fail "two runs held the stock at once (a hold starts at $start, before $previous_end)"
    previous_end=$end
    log "hold $start-$end on $worker"
  done < <(printf '%s\n' "${holds[@]}" | sort -n)
}

smoke_distributed() {
  local run_id killed_at
  wait_service_healthy worker-1
  wait_service_healthy worker-2
  smoke_lock
  # Only worker-1 consumes while the run starts, so the run is in its hands.
  compose stop worker-2 >/dev/null 2>&1
  run_id="$(start_run /api/runs '{"orderId":"ord_2101","item":"desk lamp","quantity":3}')"
  log "started $run_id with worker-1 alone"
  # Each step works about 4 s: at 6 s worker-1 is in the middle of the second one.
  sleep 6
  compose start worker-2 >/dev/null 2>&1
  compose kill worker-1 >/dev/null 2>&1
  killed_at=$SECONDS
  log "worker-2 started, worker-1 killed mid-run"
  wait_completed "$base_url/api/runs/$run_id"
  log "completed $((SECONDS - killed_at))s after the kill"
  curl --silent "$base_url/api/runs/$run_id" | grep -q '"worker":"worker-2"' ||
    fail "no step ran on worker-2: the run did not move to the surviving worker"
}

log "building and starting the stack (project $project)"
compose up --detach --build --quiet-pull
wait_healthy
"smoke_${example//-/_}"
result="PASS"
