#!/bin/bash
# Runs the another-member-dies scenario against a live LWS and checks the pass
# criteria in docs/failures/another-member-dies.md: the group already serves
# below full after one member died, a second member dies, and IRO removes it in
# one reconfig that names only members still admitted.
#
# Usage: run.sh [rank]
# Env: NAMESPACE, POD, CONTAINER, RANKS, EXPECT_ADMITTED, APIPORT, STATE_CM,
#      MODEL, IRO_DEPLOY, IRO_NAMESPACE, RECOVERY_TIMEOUT, LOAD_TOKENS,
#      KILL_DELAY, KUBE_CONTEXT, KUBE_SERVER, KUBE_TLS_SERVER_NAME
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

rank=${1:-1}
ns=${NAMESPACE:?set NAMESPACE}
pod=${POD:-dsv2lite-0}
container=${CONTAINER:-vllm}
ranks=${RANKS:-4}
adm=${EXPECT_ADMITTED:-$((ranks - 1))}
target=$((adm - 1))
first=${APIPORT:-8000}
cm=${STATE_CM:-dsv2lite-ft-state}
model=${MODEL:-deepseek-ai/DeepSeek-V2-Lite}
iro=${IRO_DEPLOY:-iro}
iro_ns=${IRO_NAMESPACE:-$ns}
recovery=${RECOVERY_TIMEOUT:-300}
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

dead_state() {
  kubectl -n "$ns" get cm "$cm" -o jsonpath='{.data.state\.json}' 2>/dev/null |
    python3 -c '
import json, sys
want = sys.argv[1]
try:
    d = json.load(sys.stdin)
except Exception:
    print("none")
    raise SystemExit
for k, v in (d.get("members") or {}).items():
    if k.startswith(want + "@"):
        print(v)
        raise SystemExit
print("absent")
' "dp$rank"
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
if [ "$before_phase" = serving ] && [ "$(admitted_in "$before_members")" = "$adm" ]; then
  pass "group serving with $adm members"
else
  fail "group is not serving with $adm members; run the first-death scenario before this"
fi

members_of >/tmp/another-member-dies-members.log
while read -r line; do echo "      ${line%%|*} ${line#*|}"; done </tmp/another-member-dies-members.log
excluded_before=$(awk -F'|' '$1 == "excluded" {print $2}' /tmp/another-member-dies-members.log)
admitted_before=$(awk -F'|' '$1 == "admitted" {print $2}' /tmp/another-member-dies-members.log)
if [ -n "$excluded_before" ]; then
  pass "an earlier member is already excluded: $excluded_before"
else
  fail "no member is excluded yet; this scenario continues from the first death"
fi

if printf '%s\n' "$admitted_before" | grep -q "^dp$rank@"; then
  pass "dp$rank is admitted, so it can be the second death"
else
  fail "dp$rank is not an admitted member; pick one of: $admitted_before"
fi

echo "$(statuses)" | tee /tmp/another-member-dies-status.log | while read -r line; do echo "      $line"; done
unhealthy=
for id in $admitted_before; do
  r=${id#dp}
  r=${r%%@*}
  grep -qx "dp$r healthy" /tmp/another-member-dies-status.log || unhealthy="$unhealthy dp$r"
done
if [ -z "$unhealthy" ]; then
  pass "every admitted rank reports healthy"
else
  fail "not every admitted rank reports healthy:$unhealthy"
fi

served=0
expected=0
for id in $admitted_before; do
  r=${id#dp}
  r=${r%%@*}
  expected=$((expected + 1))
  code=$(completion "$r" 6)
  [ "$code" = 200 ] && served=$((served + 1)) || note "baseline dp$r http=$code"
done
if [ "$served" -eq "$expected" ]; then
  pass "baseline completion on every admitted rank"
else
  fail "baseline completion on $served of $expected admitted ranks"
fi

if [ "$failures" -gt 0 ]; then
  echo "result: FAIL (preflight)"
  exit 1
fi

start=$(date -u +%FT%TZ)
loadpid=
if [ "$tokens" -gt 0 ]; then
  all=
  for id in $admitted_before; do
    r=${id#dp}
    all="$all ${r%%@*}"
  done
  "$here/load.sh" "$all" "$tokens" >/tmp/another-member-dies-load.log 2>&1 &
  loadpid=$!
  echo "== load: one $tokens-token generation per admitted rank"
  sleep "$delay"
fi

echo "== kill dp$rank (admitted, while the group serves below full)"
kill_out=$("$here/inject-another-member-dies.sh" "$rank" 2>&1)
printf '%s\n' "$kill_out" | sed 's/^/      /'
killed_iso=$(printf '%s\n' "$kill_out" | awk '/^killed_at/ {print $3}')
if [ -z "$killed_iso" ]; then
  fail "could not find dp$rank's engine"
  [ -n "$loadpid" ] && kill "$loadpid" 2>/dev/null
  echo "result: FAIL"
  exit 1
fi

echo "== recovery"
prev=
detect=
final=
outcome=timeout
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
  if [ "$phase" = recovering ] && [ -z "$detect" ]; then
    detect=$since
  fi
  if [ "$phase" = serving ] && [ "$(admitted_in "$members")" = "$target" ]; then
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
  serving) pass "group serving with $target members" ;;
  reset) fail "group was reset instead of shrinking in place" ;;
  *) fail "no outcome within ${recovery}s" ;;
esac

reconfigs=$(printf '%s\n' "$iro_log" | grep -c '"reconfig started"')
if [ "$reconfigs" -eq 1 ]; then
  pass "exactly one reconfig"
else
  fail "reconfigs started: $reconfigs"
fi

started=$(printf '%s\n' "$iro_log" | grep '"reconfig started"' | head -1)
remove=$(printf '%s' "$started" | sed -n 's/.*remove=\(\[[^]]*\]\).*/\1/p')
if [ -z "$started" ]; then
  fail "no reconfig started in IRO's log"
else
  if printf '%s' "$remove" | grep -q "dp$rank@"; then
    pass "the reconfig removes dp$rank"
  else
    fail "the reconfig does not name dp$rank; remove=$remove"
  fi
  stale=
  for id in $excluded_before; do
    printf '%s' "$remove" | grep -q "$id" && stale="$stale $id"
  done
  if [ -z "$stale" ]; then
    pass "the reconfig leaves the previously excluded members out"
  else
    fail "the reconfig names$stale, already excluded"
  fi
fi
if printf '%s' "$started" | grep -qE 'add=(null|\[\])'; then
  pass "the reconfig adds no member"
else
  fail "a reconfig adds a member"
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
  note "Pod check skipped: the group was reset, which recreates the Pod"
elif [ "$now_uid" = "$pre_uid" ] && [ "$now_restarts" = "$pre_restarts" ]; then
  pass "Pod not reset (uid ${pre_uid:0:8}, ${pre_restarts} restarts)"
else
  fail "Pod changed: uid ${pre_uid:0:8} -> ${now_uid:0:8}, restarts $pre_restarts -> $now_restarts"
fi

state=$(dead_state)
case "$state" in
  rejected) pass "dead member rejected" ;;
  excluded) pass "dead member excluded (its Pod still holds admitted members)" ;;
  *) fail "dead member state: $state" ;;
esac

still=
for id in $excluded_before; do
  members_of | grep -qx "excluded|$id" || still="$still $id"
done
if [ -z "$still" ]; then
  pass "the earlier excluded members stay excluded"
else
  fail "earlier excluded members changed state:$still"
fi

if [ "$outcome" = serving ]; then
  admitted_after=$(members_of | awk -F'|' '$1 == "admitted" {print $2}')
  served=0
  expected=0
  for id in $admitted_after; do
    r=${id#dp}
    r=${r%%@*}
    expected=$((expected + 1))
    code=$(completion "$r" 6)
    [ "$code" = 200 ] && served=$((served + 1)) || note "dp$r completion http=$code"
  done
  if [ "$served" -eq "$expected" ]; then
    pass "every surviving rank serves a completion"
  else
    fail "completions after recovery: $served of $expected"
  fi
fi

[ -n "$loadpid" ] && kill "$loadpid" 2>/dev/null

python3 - "$killed_iso" "$detect" "$final" <<'PY'
import re
import sys
from datetime import datetime

def when(s):
    if not s or s == "-":
        return None
    s = re.sub(r"\.(\d{6})\d+", r".\1", s.replace("Z", "+00:00"))
    return datetime.fromisoformat(s)

kill, detect, final = (when(s) for s in sys.argv[1:4])
if kill and detect:
    print("time to detect: %.2fs" % (detect - kill).total_seconds())
if kill and final:
    print("time to recover: %.2fs" % (final - kill).total_seconds())
PY

echo
if [ "$failures" -eq 0 ]; then
  echo "result: PASS"
  exit 0
fi
echo "result: FAIL ($failures checks)"
exit 1
