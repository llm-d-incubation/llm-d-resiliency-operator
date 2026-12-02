#!/bin/bash
# Runs the several-members-die scenario against a live LWS and checks the pass
# criteria in docs/failures/several-members-die.md: two ranks' engines are
# killed in one event while all ranks generate, IRO removes both in a single
# reconfig, the survivors are verified and serve, and neither the Pod nor the
# group is reset.
#
# Usage: run.sh ["1 2"]
# Env: NAMESPACE, POD, CONTAINER, RANKS, APIPORT, STATE_CM, MODEL, IRO_DEPLOY,
#      IRO_NAMESPACE, RECOVERY_TIMEOUT, LOAD_TOKENS, KILL_DELAY, KUBE_CONTEXT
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

killranks=${1:-1 2}
killcount=0
for r in $killranks; do killcount=$((killcount + 1)); done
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
tokens=${LOAD_TOKENS:-16384}
delay=${KILL_DELAY:-6}
target=$((ranks - killcount))
storeport=${STORE_PORT:-29600}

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

admitted_in() {
  printf '%s' "$1" | tr ',' '\n' | awk -F: '$1 == "admitted" {print $2}'
}

dead_states() {
  kubectl -n "$ns" get cm "$cm" -o jsonpath='{.data.state\.json}' 2>/dev/null |
    python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    print("unreadable")
    raise SystemExit
members = d.get("members") or {}
for rank in sys.argv[1:]:
    state = "absent"
    for k, v in members.items():
        if k.startswith("dp" + rank + "@"):
            state = v
    print("dp%s=%s" % (rank, state))
' $killranks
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

store_listening() {
  remote "$1" <<'REMOTE'
port=$1
python3 -c '
import sys
want = int(sys.argv[1])
for path in ("/proc/net/tcp", "/proc/net/tcp6"):
    try:
        lines = open(path).read().splitlines()[1:]
    except OSError:
        continue
    for line in lines:
        fields = line.split()
        if len(fields) < 4 or fields[3] != "0A":
            continue
        if int(fields[1].split(":")[1], 16) == want:
            print("listening")
            raise SystemExit
print("absent")
' "$port"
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
echo "      journal $before"
if [ "$before_phase" = serving ] && [ "$(admitted_in "${before##*|}")" = "$ranks" ]; then
  pass "group serving with $ranks members"
else
  fail "group is not serving with $ranks members; wait for it before running this"
fi

echo "$(statuses)" | tee /tmp/several-members-die-status.log | while read -r line; do echo "      $line"; done
if [ "$(grep -cE ' healthy$' /tmp/several-members-die-status.log)" -eq "$ranks" ]; then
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
  "$here/load.sh" "$all" "$tokens" >/tmp/several-members-die-load.log 2>&1 &
  loadpid=$!
  echo "== load: one $tokens-token generation per rank"
  sleep "$delay"
fi

echo "== kill ranks: $killranks"
kill_out=$("$here/inject-several-members-die.sh" "$killranks" 2>&1)
printf '%s\n' "$kill_out" | sed 's/^/      /'
killed_iso=$(printf '%s\n' "$kill_out" | awk '/^killed_at/ {print $3}')
if [ -z "$killed_iso" ]; then
  fail "could not find the ranks' engines"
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
  missing=
  for r in $killranks; do
    printf '%s' "$remove" | grep -q "dp$r@" || missing="$missing dp$r"
  done
  if [ -z "$missing" ]; then
    pass "the reconfig removes ranks $killranks in one change"
  else
    fail "the reconfig does not name$missing; remove=$remove"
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

while read -r line; do
  case "${line#*=}" in
    rejected) pass "${line%%=*} rejected" ;;
    excluded) pass "${line%%=*} excluded (its Pod still holds admitted members)" ;;
    *) fail "${line%%=*} state ${line#*=}" ;;
  esac
done <<EOF
$(dead_states)
EOF

if [ "$outcome" = serving ]; then
  r=0
  served=0
  expected=0
  while [ "$r" -lt "$ranks" ]; do
    if ! printf '%s\n' $killranks | grep -qx "$r"; then
      expected=$((expected + 1))
      code=$(completion "$r" 6)
      [ "$code" = 200 ] && served=$((served + 1)) || note "dp$r completion http=$code"
    fi
    r=$((r + 1))
  done
  if [ "$served" -eq "$expected" ]; then
    pass "every surviving rank serves a completion"
  else
    fail "completions after recovery: $served of $expected"
  fi

  if printf '%s\n' $killranks | grep -qx 0; then
    survivor_min=
    r=0
    while [ "$r" -lt "$ranks" ]; do
      if ! printf '%s\n' $killranks | grep -qx "$r"; then
        survivor_min=$r
        break
      fi
      r=$((r + 1))
    done
    want=$((storeport + survivor_min))
    if [ "$(store_listening "$want")" = listening ]; then
      pass "the store moved to dp$survivor_min on port $want"
    else
      fail "no listener on port $want for the new store host dp$survivor_min"
    fi
  else
    note "store check skipped: the removed ranks do not include dp0, the store host"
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
