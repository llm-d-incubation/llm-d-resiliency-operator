#!/bin/bash
# Runs the reconfig-fails scenario against a live LWS and checks the pass
# criteria in docs/failures/reconfig-fails.md: the group loses more ranks than
# the expert redundancy covers, the scale-down the policy proposes fails while
# it applies, and IRO resets the whole group instead of keeping a partial
# membership.
#
# Usage: run.sh ["1 2 3"]
# Env: NAMESPACE, POD, CONTAINER, RANKS, APIPORT, STATE_CM, MODEL, IRO_DEPLOY,
#      IRO_NAMESPACE, RESET_TIMEOUT, RECOVERY_TIMEOUT, LOAD_TOKENS, KILL_DELAY,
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

killranks=${1:-1 2 3}
killcount=0
for r in $killranks; do killcount=$((killcount + 1)); done
ns=${NAMESPACE:?set NAMESPACE}
pod=${POD:-dsv2lite-0}
container=${CONTAINER:-vllm}
ranks=${RANKS:-4}
target=$((ranks - killcount))
first=${APIPORT:-8000}
cm=${STATE_CM:-dsv2lite-ft-state}
model=${MODEL:-deepseek-ai/DeepSeek-V2-Lite}
iro=${IRO_DEPLOY:-iro}
iro_ns=${IRO_NAMESPACE:-$ns}
reset_timeout=${RESET_TIMEOUT:-300}
recovery=${RECOVERY_TIMEOUT:-900}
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
if [ "$before_phase" = serving ] && [ "$(admitted_in "$before_members")" = "$ranks" ]; then
  pass "group serving with $ranks members"
else
  fail "group is not serving with $ranks members; wait for it before running this"
fi

members_before=$(members_of | awk -F'|' '$1 == "admitted" {print $2}' | sort)

echo "$(statuses)" | tee /tmp/reconfig-fails-status.log | while read -r line; do echo "      $line"; done
if [ "$(grep -cE ' healthy$' /tmp/reconfig-fails-status.log)" -eq "$ranks" ]; then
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
loadpid=
if [ "$tokens" -gt 0 ]; then
  all=$(seq 0 $((ranks - 1)) | tr '\n' ' ')
  "$here/load.sh" "$all" "$tokens" >/tmp/reconfig-fails-load.log 2>&1 &
  loadpid=$!
  echo "== load: one $tokens-token generation per rank"
  sleep "$delay"
fi

echo "== kill ranks: $killranks (one survivor holds fewer slots than the experts)"
kill_out=$("$here/inject-reconfig-fails.sh" "$killranks" 2>&1)
printf '%s\n' "$kill_out" | sed 's/^/      /'
killed_iso=$(printf '%s\n' "$kill_out" | awk '/^killed_at/ {print $3}')
if [ -z "$killed_iso" ]; then
  fail "could not find the ranks' engines"
  [ -n "$loadpid" ] && kill "$loadpid" 2>/dev/null
  echo "result: FAIL"
  exit 1
fi

echo "== wait for the failed reconfig"
outcome=timeout
reset_since=
reset_reason=
elapsed=0
prev=
while [ "$elapsed" -lt "$reset_timeout" ]; do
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
  members=${rest#*|}
  if [ "$phase" = starting ] && [ "$since" != "$before_since" ]; then
    outcome=reset
    reset_since=$since
    reset_reason=$reason
    break
  fi
  if [ "$phase" = serving ] && [ "$(admitted_in "$members")" = "$target" ]; then
    outcome=served
    break
  fi
  sleep 2
  elapsed=$((elapsed + 2))
done

case "$outcome" in
  reset) pass "the group reset after the failed reconfig" ;;
  served) fail "the reconfig succeeded and the group serves with $target members; the redundancy was enough" ;;
  *) fail "no outcome within ${reset_timeout}s" ;;
esac
case "$reset_reason" in
  *reconfig_failed*) pass "the reset reason names the failed reconfig" ;;
  *) fail "the reset reason does not name reconfig_failed: $reset_reason" ;;
esac

iro_log=$(kubectl -n "$iro_ns" logs "deploy/$iro" --since-time="$start" 2>/dev/null)

reconfigs=$(printf '%s\n' "$iro_log" | grep -c '"reconfig started"')
if [ "$reconfigs" -eq 1 ]; then
  pass "exactly one reconfig"
else
  fail "reconfigs started: $reconfigs"
fi
started=$(printf '%s\n' "$iro_log" | grep '"reconfig started"' | head -1)
missing=
for r in $killranks; do
  printf '%s' "$started" | grep -q "dp$r@" || missing="$missing dp$r"
done
if [ -n "$started" ] && [ -z "$missing" ]; then
  pass "the reconfig removes ranks $killranks"
else
  fail "the reconfig does not name$missing"
fi
if printf '%s' "$started" | grep -qE 'add=(null|\[\])'; then
  pass "the reconfig adds no member"
else
  fail "the reconfig adds a member"
fi

finished=$(printf '%s\n' "$iro_log" | grep '"reconfig finished"' | grep -E 'state="Failed".*scope="Group"' | head -1)
if [ -n "$finished" ]; then
  pass "the engine reported the reconfig failed with group scope"
else
  fail "no group-scoped Failed progress in IRO's log"
fi

resets=$(printf '%s\n' "$iro_log" | grep '"group reset requested"')
if [ -n "$resets" ] && [ "$(printf '%s\n' "$resets" | grep -c .)" -eq 1 ]; then
  pass "exactly one group reset"
else
  fail "group resets requested: $(printf '%s\n' "$resets" | grep -c .)"
fi
if printf '%s' "$resets" | grep -q 'reason="reconfig_failed"'; then
  pass "the reset names the failed reconfig"
else
  fail "the reset reason is not reconfig_failed: $resets"
fi

pod_resets=$(printf '%s\n' "$iro_log" | grep -c '"pod reset requested"')
if [ "$pod_resets" -eq 0 ]; then
  pass "no per-Pod reset was attempted"
else
  fail "per-Pod resets requested: $pod_resets"
fi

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
  if [ "$phase" = serving ] && [ "$(admitted_in "$members")" = "$ranks" ]; then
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

now_uid=$(kubectl -n "$ns" get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null)
if [ -n "$now_uid" ] && [ "$now_uid" != "$pre_uid" ]; then
  pass "the Pod was replaced (uid ${pre_uid:0:8} -> ${now_uid:0:8})"
else
  fail "the Pod was not replaced"
fi

members_after=$(members_of | awk -F'|' '$1 == "admitted" {print $2}' | sort)
shared=$(comm -12 <(printf '%s\n' "$members_before") <(printf '%s\n' "$members_after"))
if [ -z "$shared" ]; then
  pass "no member of the failed attempt is still admitted"
else
  fail "members of the failed attempt are still admitted: $(printf '%s' "$shared" | tr '\n' ' ')"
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

python3 - "$killed_iso" "$reset_since" "$final" <<'PY'
import re
import sys
from datetime import datetime

def when(s):
    if not s or s == "-":
        return None
    s = re.sub(r"\.(\d{6})\d+", r".\1", s.replace("Z", "+00:00"))
    return datetime.fromisoformat(s)

killed, reset, final = (when(s) for s in sys.argv[1:4])
if killed and reset:
    print("time to the reset: %.2fs" % (reset - killed).total_seconds())
if killed and final:
    print("time to serve again: %.0fs" % (final - killed).total_seconds())
PY

echo
if [ "$failures" -eq 0 ]; then
  echo "result: PASS"
  exit 0
fi
echo "result: FAIL ($failures checks)"
exit 1
