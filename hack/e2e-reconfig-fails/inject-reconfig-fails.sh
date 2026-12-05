#!/bin/sh
# Kill several ranks' engines inside the dsv2lite Pod in one remote invocation,
# so the exits land in the same observation, and leave their API servers up.
# VLLM_KEEP_ALIVE_ON_ENGINE_DEATH=1 keeps each server alive when its engine
# exits, so /v1/fault_tolerance/status on that rank reports it dead instead of
# the container restarting and taking the other ranks with it. Killing more
# ranks than the expert redundancy covers makes the scale-down the policy
# proposes fail while it applies, which is what this harness checks.
#
# Usage: inject-reconfig-fails.sh ["1 2 3"] [probe]
#   ranks  data parallel ranks to kill (default "1 2 3": one survivor, which
#          cannot host every expert, and it is the DP coordinator so the store
#          host keeps running)
#   probe  print the process trees and exit without killing anything
# Env: NAMESPACE, POD, KUBE_CONTEXT
set -eu
ranks=${1:-1 2 3}
mode=${2:-kill}
ns=${NAMESPACE:?set NAMESPACE}
pod=${POD:-dsv2lite-0}

kube_context=${KUBE_CONTEXT:?set KUBE_CONTEXT}
kube_server=${KUBE_SERVER:-}
kube_tls_name=${KUBE_TLS_SERVER_NAME:-}
kubectl() {
  if [ -n "$kube_server" ]; then
    command kubectl --context "$kube_context" --server "$kube_server" --tls-server-name "$kube_tls_name" "$@"
  else
    command kubectl --context "$kube_context" "$@"
  fi
}

kubectl -n "$ns" exec -i "$pod" -c vllm -- /bin/sh -s -- "$ranks" "$mode" <<'REMOTE'
ranks=$1
mode=$2

children() {
  cat "/proc/$1/task/$1/children" 2>/dev/null || true
}

find_rank() {
  want=$1
  for d in /proc/[0-9]*; do
    pid=${d#/proc/}
    cmd=$(tr '\0' ' ' < "$d/cmdline" 2>/dev/null || true)
    case "$cmd" in
      *"--data-parallel-rank $want "*) echo "$pid"; return 0;;
    esac
  done
  return 1
}

describe() {
  pid=$1
  printf 'pid=%s cmd=%s\n' "$pid" "$(tr '\0' ' ' < /proc/$pid/cmdline 2>/dev/null | cut -c1-160)"
  for c in $(children "$pid"); do
    printf '  child pid=%s cmd=%s\n' "$c" "$(tr '\0' ' ' < /proc/$c/cmdline 2>/dev/null | cut -c1-160)"
  done
}

engines=
for rank in $ranks; do
  api=$(find_rank "$rank") || { echo "no process serving rank $rank" >&2; exit 1; }
  echo "rank $rank api server:"
  describe "$api"
  engine=
  for c in $(children "$api"); do
    cmd=$(tr '\0' ' ' < /proc/$c/cmdline 2>/dev/null || true)
    case "$cmd" in
      *EngineCore*) engine=$c;;
    esac
  done
  if [ -z "$engine" ]; then
    echo "no EngineCore child under pid $api; killing the server for rank $rank instead" >&2
    engine=$api
  fi
  engines="$engines $rank:$engine"
done

[ "$mode" = probe ] && exit 0

printf 'killed_at %s %s\n' "$(date +%s.%N)" "$(date -u +%FT%T.%NZ)"
for entry in $engines; do
  rank=${entry%%:*}
  pid=${entry#*:}
  echo "killing pid $pid (rank $rank engine)"
  kill -9 "$pid"
done
REMOTE
