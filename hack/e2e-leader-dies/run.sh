#!/bin/bash
# Runs the idle-failover variant of docs/failures/leader-dies.md against a live
# LWS: the IRO Pod is deleted while the group serves and nothing is in flight,
# and the run checks that the replacement leader continues from the journal with
# the record unchanged and no reset.
#
# Usage: run.sh
# Env: NAMESPACE, POD, CONTAINER, RANKS, APIPORT, STATE_CM, MODEL, IRO_DEPLOY,
#      IRO_NAMESPACE, LEASE_TIMEOUT, KUBE_CONTEXT, KUBE_SERVER,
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
lease_timeout=${LEASE_TIMEOUT:-180}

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
pod_state=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.status.phase}/{.status.containerStatuses[0].ready}/{.metadata.uid}/{.status.containerStatuses[0].restartCount}' 2>/dev/null)
pre_uid=$(printf '%s' "$pod_state" | cut -d/ -f3)
pre_restarts=$(printf '%s' "$pod_state" | cut -d/ -f4)
case "$pod_state" in
  Running/true/*) pass "pod $pod running and ready" ;;
  *) fail "pod $pod state $pod_state" ;;
esac

before=$(journal)
before_phase=${before%%|*}
before_members=${before##*|}
echo "      journal $before"
if [ "$before_phase" = serving ] && [ "$(printf '%s' "$before_members" | tr ',' '\n' | awk -F: '$1 == "admitted" {print $2}')" = "$ranks" ]; then
  pass "group serving with $ranks members"
else
  fail "group is not serving with $ranks members; wait for it before running this"
fi

record_before=$(kubectl -n "$ns" get cm "$cm" -o jsonpath='{.data.state\.json}' 2>/dev/null | sha256sum | cut -d' ' -f1)
members_before=$(members_of | awk -F'|' '$1 == "admitted" {print $2}' | sort)

r=0
served=0
while [ "$r" -lt "$ranks" ]; do
  code=$(completion "$r" 6)
  [ -z "$code" ] && code=$(completion "$r" 6)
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
iro_pod=$(kubectl -n "$iro_ns" get pods -l app="$iro" -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.name}{"\n"}{end}' 2>/dev/null | head -1)
if [ -z "$iro_pod" ]; then
  fail "could not find a running IRO pod"
  echo "result: FAIL"
  exit 1
fi

echo "== delete the IRO leader while nothing is in flight"
echo "      deleting $iro_pod"
kubectl -n "$iro_ns" delete pod "$iro_pod" --wait=false 2>&1 | sed 's/^/      /'
deleted_at=$(date -u +%FT%TZ)

echo "== wait for a new leader"
lease_at=
elapsed=0
while [ "$elapsed" -lt "$lease_timeout" ]; do
  new_pod=$(kubectl -n "$iro_ns" get pods -l app="$iro" -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.name}{"\n"}{end}' 2>/dev/null | grep -v "^$iro_pod$" | head -1)
  if [ -n "$new_pod" ]; then
    if kubectl -n "$iro_ns" logs "pod/$new_pod" --since-time="$start" 2>/dev/null | grep -q "Successfully acquired lease"; then
      lease_at=$(date -u +%FT%TZ)
      break
    fi
  fi
  sleep 2
  elapsed=$((elapsed + 2))
done

if [ -n "$lease_at" ]; then
  pass "a replacement IRO Pod acquired the leader lease ($new_pod)"
else
  fail "no new leader within ${lease_timeout}s"
fi

after=$(journal)
after_members=${after##*|}
if [ "$after" = "$before" ]; then
  pass "the journal record is unchanged after the failover"
else
  fail "the journal changed: $(printf '%s' "$before") -> $(printf '%s' "$after")"
fi

record_after=$(kubectl -n "$ns" get cm "$cm" -o jsonpath='{.data.state\.json}' 2>/dev/null | sha256sum | cut -d' ' -f1)
if [ "$record_after" = "$record_before" ]; then
  pass "the journal was not rewritten"
else
  fail "the journal record was rewritten"
fi

members_after=$(members_of | awk -F'|' '$1 == "admitted" {print $2}' | sort)
if [ "$members_after" = "$members_before" ]; then
  pass "the same members are still admitted"
else
  fail "members changed: $(printf '%s' "$members_before" | tr '\n' ' ') -> $(printf '%s' "$members_after" | tr '\n' ' ')"
fi

now_uid=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null)
now_restarts=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.status.containerStatuses[0].restartCount}' 2>/dev/null)
if [ "$now_uid" = "$pre_uid" ] && [ "$now_restarts" = "$pre_restarts" ]; then
  pass "the group's Pod was not touched (uid ${pre_uid:0:8}, ${now_restarts} restarts)"
else
  fail "the group's Pod changed: $pre_uid/$pre_restarts -> $now_uid/$now_restarts"
fi

new_log=$(kubectl -n "$iro_ns" logs "deploy/$iro" --since-time="$start" 2>/dev/null)
resets=$(printf '%s\n' "$new_log" | grep -c '"group reset requested"')
reconfigs=$(printf '%s\n' "$new_log" | grep -c '"reconfig started"')
pod_resets=$(printf '%s\n' "$new_log" | grep -c '"pod reset requested"')
if [ "$resets" -eq 0 ] && [ "$reconfigs" -eq 0 ] && [ "$pod_resets" -eq 0 ]; then
  pass "the new leader sent no reconfig and requested no reset"
else
  fail "the new leader acted: resets $resets, reconfigs $reconfigs, pod resets $pod_resets"
fi

r=0
served=0
while [ "$r" -lt "$ranks" ]; do
  code=$(completion "$r" 6)
  [ -z "$code" ] && code=$(completion "$r" 6)
  [ "$code" = 200 ] && served=$((served + 1)) || note "dp$r completion http=$code"
  r=$((r + 1))
done
if [ "$served" -eq "$ranks" ]; then
  pass "every rank still serves a completion"
else
  fail "completions after the failover: $served of $ranks"
fi

python3 - "$deleted_at" "$lease_at" <<'PY'
import re
import sys
from datetime import datetime

def when(s):
    if not s or s == "-":
        return None
    s = re.sub(r"\.(\d{6})\d+", r".\1", s.replace("Z", "+00:00"))
    return datetime.fromisoformat(s)

deleted, lease = (when(s) for s in sys.argv[1:3])
if deleted and lease:
    print("time to a new leader: %.1fs" % (lease - deleted).total_seconds())
PY

echo
if [ "$failures" -eq 0 ]; then
  echo "result: PASS"
  exit 0
fi
echo "result: FAIL ($failures checks)"
exit 1
