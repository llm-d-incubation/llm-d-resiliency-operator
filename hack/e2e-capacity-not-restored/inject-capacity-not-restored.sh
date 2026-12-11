#!/bin/sh
# Kill one rank's engine inside the dsv2lite Pod, leaving its API server up.
# VLLM_KEEP_ALIVE_ON_ENGINE_DEATH=1 keeps the server alive when the engine
# exits, so /v1/fault_tolerance/status on that rank reports it dead instead of
# the container restarting and taking the other ranks with it. With
# --ft-capacity-restore=reset-all the removal this triggers is followed by a
# full group reset, which is the ending this harness checks.
#
# Usage: inject-capacity-not-restored.sh [rank] [probe]
#   rank   data parallel rank to kill (default 2: not the DP coordinator)
#   probe  print the process tree and exit without killing anything
# Env: NAMESPACE, POD, KUBE_CONTEXT
set -eu
rank=${1:-2}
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

kubectl -n "$ns" exec -i "$pod" -c vllm -- /bin/sh -s -- "$rank" "$mode" <<'REMOTE'
rank=$1
mode=$2

children() {
  cat "/proc/$1/task/$1/children" 2>/dev/null || true
}

find_rank() {
  for d in /proc/[0-9]*; do
    pid=${d#/proc/}
    cmd=$(tr '\0' ' ' < "$d/cmdline" 2>/dev/null || true)
    case "$cmd" in
      *"--data-parallel-rank $rank "*) echo "$pid"; return 0;;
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

api=$(find_rank) || { echo "no process serving rank $rank" >&2; exit 1; }
echo "rank $rank api server:"
describe "$api"

[ "$mode" = probe ] && exit 0

engine=
for c in $(children "$api"); do
  cmd=$(tr '\0' ' ' < /proc/$c/cmdline 2>/dev/null || true)
  case "$cmd" in
    *EngineCore*) engine=$c;;
  esac
done
if [ -z "$engine" ]; then
  echo "no EngineCore child under pid $api; killing the server instead" >&2
  engine=$api
fi
echo "killing pid $engine (rank $rank engine)"
printf 'killed_at %s %s\n' "$(date +%s.%N)" "$(date -u +%FT%T.%NZ)"
kill -9 "$engine"
REMOTE
