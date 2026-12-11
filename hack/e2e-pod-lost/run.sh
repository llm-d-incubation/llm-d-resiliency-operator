#!/bin/bash
# Runs the pod-lost scenario against a live LWS and checks the pass criteria in
# docs/failures/pod-lost.md for a workload that recreates the whole group: the
# Pod is deleted, IRO sees the group recreated rather than acting on the lost
# members, and a new group starts with new member identities.
#
# Usage: run.sh
# Env: NAMESPACE, POD, CONTAINER, RANKS, APIPORT, STATE_CM, MODEL, IRO_DEPLOY,
#      IRO_NAMESPACE, DETECT_TIMEOUT, RECOVERY_TIMEOUT, KUBE_CONTEXT,
#      KUBE_SERVER, KUBE_TLS_SERVER_NAME
set -u
here=$(cd "$(dirname "$0")" && pwd)

kube_context=${KUBE_CONTEXT:?set KUBE_CONTEXT}
kube_server=${KUBE_SERVER:-}
kube_tls_name=${KUBE_TLS_SERVER_NAME:-}
if [ -n "$kube_server" ] && [ -z "$kube_tls_name" ]; then
  echo "KUBE_TLS_SERVER_NAME is required with KUBE_SERVER" >&2
  exit 1
fi
kubectl() {
  if [ -n "$kube_server" ]; then
    command kubectl --context "$kube_context" --server "$kube_server" --tls-server-name "$kube_tls_name" "$@"
  else
    command kubectl --context "$kube_context" "$@"
  fi
}

ns=${NAMESPACE:?set NAMESPACE}
pod=${POD:-dsv2lite-0}
container=${CONTAINER:-vllm}
ranks=${RANKS:-4}
first=${APIPORT:-8000}
cm=${STATE_CM:-dsv2lite-ft-state}
model=${MODEL:-deepseek-ai/DeepSeek-V2-Lite}
iro=${IRO_DEPLOY:-iro}
iro_ns=${IRO_NAMESPACE:-$ns}
detect_timeout=${DETECT_TIMEOUT:-300}
recovery=${RECOVERY_TIMEOUT:-900}

failures=0
pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*"; failures=$((failures + 1)); }
note() { printf '      %s\n' "$*"; }

remote() {
  kubectl -n "$ns" exec -i "$pod" -c "$container" -- /bin/sh -s -- "$@"
}

journal() {
  kubectl -n "$ns" get cm "$cm" -o jsonpath='{.data.state\.json}' 2>/dev/null |
    python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    print("none|-|-|-")
    raise SystemExit
tally = {}
for v in (d.get("members") or {}).values():
    tally[str(v)] = tally.get(str(v), 0) + 1
print("%s|%s|%s|%s" % (
    d.get("phase"), d.get("since"), (d.get("reason") or "-").replace("\n", " "),
    ",".join("%s:%d" % (k, v) for k, v in sorted(tally.items())) or "none"))
'
}

members_of() {
  kubectl -n "$ns" get cm "$cm" -o jsonpath='{.data.state\.json}' 2>/dev/null |
    python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    raise SystemExit
for k, v in sorted((d.get("members") or {}).items()):
    print("%s|%s" % (v, k))
'
}

completion() {
  remote "$first" "$1" "$2" "$model" <<'REMOTE'
first=$1
r=$2
max=$3
model=$4
curl -s -m 120 -o /dev/null -w '%{http_code}' \
  "http://127.0.0.1:$((first + r))/v1/completions" \
  -H 'Content-Type: application/json' \
  -d "{\"model\":\"$model\",\"prompt\":\"The capital of France is\",\"max_tokens\":$max,\"temperature\":0}"
REMOTE
}

echo "== preflight"
pod_state=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.status.phase}/{.status.containerStatuses[0].ready}/{.metadata.uid}' 2>/dev/null)
pre_uid=$(printf '%s' "$pod_state" | cut -d/ -f3)
case "$pod_state" in
  Running/true/*) pass "pod $pod running and ready" ;;
  *) fail "pod $pod state $pod_state" ;;
esac

before=$(journal)
before_phase=${before%%|*}
before_rest=${before#*|}
before_since=${before_rest%%|*}
before_members=${before##*|}
echo "      journal $before"
if [ "$before_phase" = serving ] && [ "$(printf '%s' "$before_members" | tr ',' '\n' | awk -F: '$1 == "admitted" {print $2}')" = "$ranks" ]; then
  pass "group serving with $ranks members"
else
  fail "group is not serving with $ranks members; wait for it before running this"
fi

members_before=$(members_of | awk -F'|' '$1 == "admitted" {print $2}' | sort)

r=0
served=0
while [ "$r" -lt "$ranks" ]; do
  code=$(completion "$r" 6)
  [ "$code" = 200 ] && served=$((served + 1)) || note "baseline dp$r http=$code"
  r=$((r + 1))
done
if [ "$served" -eq "$ranks" ]; then
  pass "baseline completion on every rank"
else
  fail "baseline completion on $served of $ranks ranks"
fi

if [ "$failures" -gt 0 ]; then
  echo "result: FAIL (preflight)"
  exit 1
fi

start=$(date -u +%FT%TZ)
echo "== delete pod $pod"
delete_out=$(kubectl -n "$ns" delete pod "$pod" --wait=false 2>&1)
printf '%s\n' "$delete_out" | sed 's/^/      /'
deleted_iso=$(date -u +%FT%TZ)
echo "      deleted_at $deleted_iso"

echo "== wait for IRO to start a new group"
outcome=timeout
start_since=
start_reason=
elapsed=0
prev=
while [ "$elapsed" -lt "$detect_timeout" ]; do
  cur=$(journal)
  if [ "$cur" != "$prev" ]; then
    echo "      $(date -u +%H:%M:%S) $cur"
    prev=$cur
  fi
  phase=${cur%%|*}
  rest=${cur#*|}
  since=${rest%%|*}
  rest=${rest#*|}
  reason=${rest%%|*}
  if [ "$phase" = starting ] && [ "$since" != "$before_since" ]; then
    outcome=starting
    start_since=$since
    start_reason=$reason
    break
  fi
  sleep 2
  elapsed=$((elapsed + 2))
done

if [ "$outcome" = starting ]; then
  pass "IRO started over instead of acting on the lost members"
else
  fail "no new group started within ${detect_timeout}s"
fi
case "$start_reason" in
  *"new group"*) pass "the restart is a new group" ;;
  *) fail "the restart reason is not a new group: $start_reason" ;;
esac

echo "== wait for the new group to serve"
final=
elapsed=0
while [ "$elapsed" -lt "$recovery" ]; do
  cur=$(journal)
  if [ "$cur" != "$prev" ]; then
    echo "      $(date -u +%H:%M:%S) $cur"
    prev=$cur
  fi
  phase=${cur%%|*}
  rest=${cur#*|}
  since=${rest%%|*}
  rest=${rest#*|}
  members=${rest#*|}
  if [ "$phase" = serving ] && [ "$(printf '%s' "$members" | tr ',' '\n' | awk -F: '$1 == "admitted" {print $2}')" = "$ranks" ]; then
    outcome=serving
    final=$since
    break
  fi
  sleep 5
  elapsed=$((elapsed + 5))
done

case "$outcome" in
  serving) pass "the new group serves with $ranks members" ;;
  *) fail "no serving group within ${recovery}s" ;;
esac

iro_log=$(kubectl -n "$iro_ns" logs "deploy/$iro" --since-time="$start" 2>/dev/null)

reconfigs=$(printf '%s\n' "$iro_log" | grep -c '"reconfig started"')
if [ "$reconfigs" -eq 0 ]; then
  pass "no reconfig was sent"
else
  fail "reconfigs started: $reconfigs"
fi

resets=$(printf '%s\n' "$iro_log" | grep -c '"group reset requested"')
if [ "$resets" -eq 0 ]; then
  pass "no group reset was requested"
else
  fail "group resets requested: $resets"
fi

now_uid=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null)
if [ "$now_uid" != "$pre_uid" ]; then
  pass "the Pod was replaced (uid ${pre_uid:0:8} -> ${now_uid:0:8})"
else
  fail "the Pod was not replaced"
fi

members_after=$(members_of | awk -F'|' '$1 == "admitted" {print $2}' | sort)
shared=$(comm -12 <(printf '%s\n' "$members_before") <(printf '%s\n' "$members_after"))
if [ -z "$shared" ]; then
  pass "every admitted member is new"
else
  fail "old members are still admitted: $(printf '%s' "$shared" | tr '\n' ' ')"
fi

if [ "$outcome" = serving ]; then
  r=0
  served=0
  while [ "$r" -lt "$ranks" ]; do
    code=$(completion "$r" 6)
    [ "$code" = 200 ] && served=$((served + 1)) || note "dp$r completion http=$code"
    r=$((r + 1))
  done
  if [ "$served" -eq "$ranks" ]; then
    pass "every rank serves a completion"
  else
    fail "completions after recovery: $served of $ranks"
  fi
fi

python3 - "$deleted_iso" "$start_since" "$final" <<'PY'
import re
import sys
from datetime import datetime

def when(s):
    if not s or s == "-":
        return None
    s = re.sub(r"\.(\d{6})\d+", r".\1", s.replace("Z", "+00:00"))
    return datetime.fromisoformat(s)

deleted, start, final = (when(s) for s in sys.argv[1:4])
if deleted and start:
    print("time to the new group: %.2fs" % (start - deleted).total_seconds())
if deleted and final:
    print("time to serve again: %.0fs" % (final - deleted).total_seconds())
PY

echo
if [ "$failures" -eq 0 ]; then
  echo "result: PASS"
  exit 0
fi
echo "result: FAIL ($failures checks)"
exit 1
