#!/bin/bash
# Runs the transient-fault scenario against a live LWS and checks the pass
# criteria in docs/failures/transient-fault.md: a rank's engine stalls, the
# peers report a fault, the group pauses with no member terminal, IRO retries
# with a reconfig that removes nobody, and the same members serve again.
#
# Usage: run.sh [rank]
# Env: NAMESPACE, POD, CONTAINER, RANKS, APIPORT, STATE_CM, MODEL, IRO_DEPLOY,
#      IRO_NAMESPACE, RECOVERY_TIMEOUT, PAUSE_TIMEOUT, LOAD_TOKENS, KILL_DELAY,
#      KUBE_CONTEXT, KUBE_SERVER, KUBE_TLS_SERVER_NAME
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
rank=${1:-$((ranks - 1))}
first=${APIPORT:-8000}
cm=${STATE_CM:-dsv2lite-ft-state}
model=${MODEL:-deepseek-ai/DeepSeek-V2-Lite}
iro=${IRO_DEPLOY:-iro}
iro_ns=${IRO_NAMESPACE:-$ns}
recovery=${RECOVERY_TIMEOUT:-300}
pause_timeout=${PAUSE_TIMEOUT:-120}
tokens=${LOAD_TOKENS:-16384}
delay=${KILL_DELAY:-6}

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

admitted_in() {
  printf '%s' "$1" | tr ',' '\n' | awk -F: '$1 == "admitted" {print $2}'
}

statuses() {
  remote "$first" "$ranks" <<'REMOTE'
first=$1
n=$2
r=0
while [ "$r" -lt "$n" ]; do
  printf 'dp%s ' "$r"
  curl -s -m 5 "http://127.0.0.1:$((first + r))/v1/fault_tolerance/status" | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin)["engines"][0]["status"])
except Exception:
    print("unreadable")
'
  r=$((r + 1))
done
REMOTE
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
before_rest=${before#*|}
before_since=${before_rest%%|*}
before_members=${before##*|}
echo "      journal $before"
if [ "$before_phase" = serving ] && [ "$(admitted_in "$before_members")" = "$ranks" ]; then
  pass "group serving with $ranks members"
else
  fail "group is not serving with $ranks members; wait for it before running this"
fi

echo "$(statuses)" | tee /tmp/transient-fault-status.log | while read -r line; do echo "      $line"; done
if [ "$(grep -cE ' healthy$' /tmp/transient-fault-status.log)" -eq "$ranks" ]; then
  pass "every rank reports healthy"
else
  fail "not every rank reports healthy"
fi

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

members_before=$(members_of | awk -F'|' '$1 == "admitted" {print $2}' | sort)

if [ "$failures" -gt 0 ]; then
  echo "result: FAIL (preflight)"
  exit 1
fi

start=$(date -u +%FT%TZ)
loadpid=
if [ "$tokens" -gt 0 ]; then
  all=$(seq 0 $((ranks - 1)) | tr '\n' ' ')
  "$here/load.sh" "$all" "$tokens" >/tmp/transient-fault-load.log 2>&1 &
  loadpid=$!
  echo "== load: one $tokens-token generation per rank"
  sleep "$delay"
fi

echo "== stall dp$rank"
pause_out=$("$here/inject-transient-fault.sh" "$rank" pause 2>&1)
printf '%s\n' "$pause_out" | sed 's/^/      /'
paused_iso=$(printf '%s\n' "$pause_out" | awk '/^paused_at/ {print $3}')
if [ -z "$paused_iso" ]; then
  fail "could not find dp$rank's engine"
  [ -n "$loadpid" ] && kill "$loadpid" 2>/dev/null
  echo "result: FAIL"
  exit 1
fi

echo "== wait for the group to report the fault"
prev=
rec=
rec_reason=
elapsed=0
while [ "$elapsed" -lt "$pause_timeout" ]; do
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
  if [ "$phase" = recovering ]; then
    rec=$since
    rec_reason=$reason
    break
  fi
  sleep 2
  elapsed=$((elapsed + 2))
done

if [ -n "$rec" ]; then
  pass "the group reported a fault while dp$rank was stalled"
  case "$rec_reason" in
    *unhealthy*) pass "the fault names a paused member, not a terminal one" ;;
    *) fail "the fault reason does not name an unhealthy member: $rec_reason" ;;
  esac
else
  fail "no fault within ${pause_timeout}s while dp$rank was stalled"
fi

echo "== resume dp$rank"
resume_out=$("$here/inject-transient-fault.sh" "$rank" resume 2>&1)
printf '%s\n' "$resume_out" | sed 's/^/      /'
resumed_iso=$(printf '%s\n' "$resume_out" | awk '/^resumed_at/ {print $3}')

echo "== recovery"
outcome=timeout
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
  if [ "$phase" = serving ] && [ "$(admitted_in "$members")" = "$ranks" ]; then
    outcome=serving
    final=$since
    break
  fi
  if [ "$phase" = starting ] && [ "$since" != "$before_since" ]; then
    outcome=reset
    final=$since
    break
  fi
  sleep 2
  elapsed=$((elapsed + 2))
done

iro_log=$(kubectl -n "$iro_ns" logs "deploy/$iro" --since-time="$start" 2>/dev/null)

case "$outcome" in
  serving) pass "group serving with $ranks members again" ;;
  reset) fail "group was reset instead of retrying in place" ;;
  *) fail "no outcome within ${recovery}s" ;;
esac

reconfigs=$(printf '%s\n' "$iro_log" | grep -c '"reconfig started"')
if [ "$reconfigs" -eq 1 ]; then
  pass "exactly one reconfig"
else
  fail "reconfigs started: $reconfigs"
fi

started=$(printf '%s\n' "$iro_log" | grep '"reconfig started"' | head -1)
if [ -z "$started" ]; then
  fail "no reconfig started in IRO's log"
else
  if printf '%s' "$started" | grep -qE 'remove=(null|\[\])' && printf '%s' "$started" | grep -qE 'add=(null|\[\])'; then
    pass "the reconfig removes and adds nobody"
  else
    fail "the reconfig changes membership: $started"
  fi
  if printf '%s' "$started" | grep -q 'reason="retry'; then
    pass "the reconfig is a retry"
  else
    fail "the reconfig reason is not a retry: $started"
  fi
fi

resets=$(printf '%s\n' "$iro_log" | grep -c '"group reset requested"')
if [ "$resets" -eq 0 ]; then
  pass "no group reset"
else
  fail "group resets requested: $resets"
fi

pod_state=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.status.phase}/{.status.containerStatuses[0].ready}/{.metadata.uid}/{.status.containerStatuses[0].restartCount}' 2>/dev/null)
now_uid=$(printf '%s' "$pod_state" | cut -d/ -f3)
now_restarts=$(printf '%s' "$pod_state" | cut -d/ -f4)
if [ "$outcome" != serving ]; then
  note "Pod check skipped: the group did not return to serving"
elif [ "$now_uid" = "$pre_uid" ] && [ "$now_restarts" = "$pre_restarts" ]; then
  pass "Pod not reset (uid ${pre_uid:0:8}, ${pre_restarts} restarts)"
else
  fail "Pod changed: uid ${pre_uid:0:8} -> ${now_uid:0:8}, restarts $pre_restarts -> $now_restarts"
fi

after=$(journal)
after_members=${after##*|}
if [ "$(admitted_in "$after_members")" = "$ranks" ] && ! printf '%s' "$after_members" | grep -q excluded; then
  pass "no member was excluded"
else
  fail "membership after the retry: $after_members"
fi

members_after=$(members_of | awk -F'|' '$1 == "admitted" {print $2}' | sort)
if [ "$members_after" = "$members_before" ]; then
  pass "the same members serve again"
else
  fail "members changed: $(printf '%s' "$members_before" | tr '\n' ' ') -> $(printf '%s' "$members_after" | tr '\n' ' ')"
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

[ -n "$loadpid" ] && kill "$loadpid" 2>/dev/null

python3 - "$paused_iso" "$resumed_iso" "$rec" "$final" <<'PY'
import re
import sys
from datetime import datetime

def when(s):
    if not s or s == "-":
        return None
    s = re.sub(r"\.(\d{6})\d+", r".\1", s.replace("Z", "+00:00"))
    return datetime.fromisoformat(s)

pause, resume, detect, final = (when(s) for s in sys.argv[1:5])
if pause and detect:
    print("time to detect: %.2fs" % (detect - pause).total_seconds())
if resume and final:
    print("time to recover: %.2fs" % (final - pause).total_seconds())
PY

echo
if [ "$failures" -eq 0 ]; then
  echo "result: PASS"
  exit 0
fi
echo "result: FAIL ($failures checks)"
exit 1
