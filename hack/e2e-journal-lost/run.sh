#!/bin/bash
# Runs the journal-lost scenario against a live LWS and checks the pass
# criteria in docs/failures/journal-lost.md: the journal ConfigMap is deleted
# while the group serves and IRO restarts on top of it, so a new leader loads an
# empty journal, records the Pods and admits every serving member without
# resetting anything.
#
# Usage: run.sh
# Env: NAMESPACE, POD, CONTAINER, RANKS, APIPORT, STATE_CM, MODEL, IRO_DEPLOY,
#      IRO_NAMESPACE, RECOVERY_TIMEOUT, KUBE_CONTEXT, KUBE_SERVER,
#      KUBE_TLS_SERVER_NAME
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
recovery=${RECOVERY_TIMEOUT:-300}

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
before_members=${before##*|}
echo "      journal $before"
if [ "$before_phase" = serving ] && [ "$(printf '%s' "$before_members" | tr ',' '\n' | awk -F: '$1 == "admitted" {print $2}')" = "$ranks" ]; then
  pass "group serving with $ranks members"
else
  fail "group is not serving with $ranks members; wait for it before running this"
fi

members_before=$(members_of | awk -F'|' '$1 == "admitted" {print $2}' | sort)
cm_uid=$(kubectl -n "$ns" get cm "$cm" -o jsonpath='{.metadata.uid}' 2>/dev/null)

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
echo "== delete the journal"
kubectl -n "$ns" delete cm "$cm" --wait=true 2>&1 | sed 's/^/      /'

echo "== restart IRO so a new leader loads the empty journal"
iro_pod=$(kubectl -n "$iro_ns" get pods -l app="$iro" -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.name}{"\n"}{end}' 2>/dev/null | head -1)
if [ -z "$iro_pod" ]; then
  fail "could not find a running IRO pod"
  echo "result: FAIL"
  exit 1
fi
echo "      deleting $iro_pod"
kubectl -n "$iro_ns" delete pod "$iro_pod" --wait=false 2>&1 | sed 's/^/      /'
deleted_at=$(date -u +%FT%TZ)

echo "== wait for the journal to come back"
outcome=timeout
serving_since=
elapsed=0
prev=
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
    serving_since=$since
    break
  fi
  sleep 2
  elapsed=$((elapsed + 2))
done

case "$outcome" in
  serving) pass "a new leader recorded the Pods and admitted the serving members" ;;
  *) fail "no serving journal within ${recovery}s" ;;
esac

now_cm_uid=$(kubectl -n "$ns" get cm "$cm" -o jsonpath='{.metadata.uid}' 2>/dev/null)
if [ -n "$now_cm_uid" ] && [ "$now_cm_uid" != "$cm_uid" ]; then
  pass "the journal was recreated (uid ${cm_uid:0:8} -> ${now_cm_uid:0:8})"
else
  fail "the journal was not recreated"
fi

members_after=$(members_of | awk -F'|' '$1 == "admitted" {print $2}' | sort)
if [ "$members_after" = "$members_before" ]; then
  pass "the same members are admitted"
else
  fail "members changed: $(printf '%s' "$members_before" | tr '\n' ' ') -> $(printf '%s' "$members_after" | tr '\n' ' ')"
fi

now_uid=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null)
if [ "$now_uid" = "$pre_uid" ]; then
  pass "the group's Pod was never reset"
else
  fail "the group's Pod changed: $pre_uid -> $now_uid"
fi

iro_log=$(kubectl -n "$iro_ns" logs "deploy/$iro" --since-time="$start" 2>/dev/null)

resets=$(printf '%s\n' "$iro_log" | grep -c '"group reset requested"')
if [ "$resets" -eq 0 ]; then
  pass "no group reset was requested"
else
  fail "group resets requested: $resets"
fi
reconfigs=$(printf '%s\n' "$iro_log" | grep -c '"reconfig started"')
if [ "$reconfigs" -eq 0 ]; then
  pass "no reconfig was sent"
else
  fail "reconfigs started: $reconfigs"
fi
pod_resets=$(printf '%s\n' "$iro_log" | grep -c '"pod reset requested"')
if [ "$pod_resets" -eq 0 ]; then
  pass "no per-Pod reset was requested"
else
  fail "per-Pod resets requested: $pod_resets"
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
    pass "every rank still serves a completion"
  else
    fail "completions after the restart: $served of $ranks"
  fi
fi

python3 - "$deleted_at" "$serving_since" <<'PY'
import re
import sys
from datetime import datetime

def when(s):
    if not s or s == "-":
        return None
    s = re.sub(r"\.(\d{6})\d+", r".\1", s.replace("Z", "+00:00"))
    return datetime.fromisoformat(s)

deleted, serving = (when(s) for s in sys.argv[1:3])
if deleted and serving:
    print("time to a serving journal: %.1fs" % (serving - deleted).total_seconds())
PY

echo
if [ "$failures" -eq 0 ]; then
  echo "result: PASS"
  exit 0
fi
echo "result: FAIL ($failures checks)"
exit 1
