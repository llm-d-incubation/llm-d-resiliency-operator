#!/bin/bash
# Runs the member-unreadable scenario against a live LWS and checks the pass
# criteria in docs/failures/member-unreadable.md: one rank's API stops
# answering while its engine keeps running, IRO treats the rank as a fault but
# never sends a plan that names it, and the group resets at the diagnosis
# deadline.
#
# Usage: run.sh [rank]
# Env: NAMESPACE, POD, CONTAINER, RANKS, APIPORT, STATE_CM, MODEL, IRO_DEPLOY,
#      IRO_NAMESPACE, DETECT_TIMEOUT, RESET_TIMEOUT, DIAGNOSIS_TIMEOUT,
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
detect_timeout=${DETECT_TIMEOUT:-30}
reset_timeout=${RESET_TIMEOUT:-150}
diagnosis=${DIAGNOSIS_TIMEOUT:-75}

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

statuses() {
  remote "$first" "$ranks" "$1" <<'REMOTE'
first=$1
n=$2
skip=$3
r=0
while [ "$r" -lt "$n" ]; do
  if [ "$r" != "$skip" ]; then
    printf 'dp%s ' "$r"
    curl -s -m 5 "http://127.0.0.1:$((first + r))/v1/fault_tolerance/status" | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin)["engines"][0]["status"])
except Exception:
    print("unreadable")
'
  fi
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

echo "$(statuses -1)" | tee /tmp/member-unreadable-status.log | while read -r line; do echo "      $line"; done
if [ "$(grep -cE ' healthy$' /tmp/member-unreadable-status.log)" -eq "$ranks" ]; then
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

if [ "$failures" -gt 0 ]; then
  echo "result: FAIL (preflight)"
  exit 1
fi

start=$(date -u +%FT%TZ)

echo "== stop dp$rank's API, leave its engine running"
pause_out=$("$here/inject-member-unreadable.sh" "$rank" pause 2>&1)
printf '%s\n' "$pause_out" | sed 's/^/      /'
paused_iso=$(printf '%s\n' "$pause_out" | awk '/^paused_at/ {print $3}')
if [ -z "$paused_iso" ]; then
  fail "could not find dp$rank's server"
  echo "result: FAIL"
  exit 1
fi

echo "== wait for IRO to report the unreadable member"
prev=
rec=
rec_reason=
rec_members=
elapsed=0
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
  if [ "$phase" = recovering ]; then
    rec=$since
    rec_reason=$reason
    rec_members=${cur##*|}
    break
  fi
  sleep 1
  elapsed=$((elapsed + 1))
done

if [ -n "$rec" ]; then
  pass "IRO reported a fault for the unreadable member"
else
  fail "no fault within ${detect_timeout}s of the API stopping"
fi
case "$rec_reason" in
  *unreachable*) pass "the fault names the member unreachable" ;;
  *) fail "the fault does not name an unreachable member: $rec_reason" ;;
esac
case "$rec_members" in
  *excluded*) fail "a member was excluded while dp$rank was unreadable: $rec_members" ;;
  *) pass "no member was excluded while dp$rank was unreadable" ;;
esac

echo "== the readable ranks still serve"
echo "$(statuses "$rank")" | tee /tmp/member-unreadable-others.log | while read -r line; do echo "      $line"; done
if [ "$(grep -cE ' healthy$' /tmp/member-unreadable-others.log)" -eq $((ranks - 1)) ]; then
  pass "every readable rank still reports healthy"
else
  fail "a readable rank did not report healthy while dp$rank was unreadable"
fi

echo "== wait for the diagnosis deadline"
outcome=timeout
reset_since=
elapsed=0
while [ "$elapsed" -lt "$reset_timeout" ]; do
  cur=$(journal)
  if [ "$cur" != "$prev" ]; then
    echo "      $(date -u +%H:%M:%S) $cur"
    prev=$cur
  fi
  phase=${cur%%|*}
  rest=${cur#*|}
  since=${rest%%|*}
  if [ "$phase" = starting ] && [ "$since" != "$before_since" ]; then
    outcome=reset
    reset_since=$since
    break
  fi
  sleep 2
  elapsed=$((elapsed + 2))
done

case "$outcome" in
  reset) pass "the group reset instead of acting on the unreadable member" ;;
  *)
    fail "no reset within ${reset_timeout}s; resuming dp$rank"
    "$here/inject-member-unreadable.sh" "$rank" resume >/dev/null 2>&1 || true
    ;;
esac

iro_log=$(kubectl -n "$iro_ns" logs "deploy/$iro" --since-time="$start" 2>/dev/null)

reconfigs=$(printf '%s\n' "$iro_log" | grep -c '"reconfig started"')
if [ "$reconfigs" -eq 0 ]; then
  pass "no reconfig was sent"
else
  fail "reconfigs started: $reconfigs"
fi

resets=$(printf '%s\n' "$iro_log" | grep '"group reset requested"')
if [ -n "$resets" ] && [ "$(printf '%s\n' "$resets" | grep -c .)" -eq 1 ]; then
  pass "exactly one group reset"
else
  fail "group resets requested: $(printf '%s\n' "$resets" | grep -c .)"
fi
if printf '%s' "$resets" | grep -q 'reason="diagnosis_deadline"'; then
  pass "the reset names the diagnosis deadline"
else
  fail "the reset reason is not diagnosis_deadline: $resets"
fi

python3 - "$paused_iso" "$rec" "$reset_since" "$diagnosis" <<'PY'
import re
import sys
from datetime import datetime

def when(s):
    if not s or s == "-":
        return None
    s = re.sub(r"\.(\d{6})\d+", r".\1", s.replace("Z", "+00:00"))
    return datetime.fromisoformat(s)

pause, detect, reset = (when(s) for s in sys.argv[1:4])
window = float(sys.argv[4])
if pause and detect:
    print("time to detect: %.2fs" % (detect - pause).total_seconds())
if detect and reset:
    waited = (reset - detect).total_seconds()
    print("time from the fault to the reset: %.2fs" % waited)
    if waited < window - 2:
        raise SystemExit("reset came %.2fs after the fault, before the %.0fs diagnosis deadline" % (waited, window))
    if waited > window + 15:
        raise SystemExit("reset came %.2fs after the fault, materially past the %.0fs deadline" % (waited, window))
PY
timing=$?
if [ "$timing" -ne 0 ]; then
  fail "the reset did not land on the diagnosis deadline"
fi

echo
if [ "$failures" -eq 0 ]; then
  echo "result: PASS"
  exit 0
fi
echo "result: FAIL ($failures checks)"
exit 1
