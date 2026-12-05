#!/bin/sh
# Stall one rank's engine inside the dsv2lite Pod and leave it stalled. The rank
# keeps its process and its API server, so nothing about it is Terminal: the
# peers report a collective fault once --cpu-distributed-timeout-seconds expires,
# and only the diagnosis deadline takes the group down.
#
# Usage: inject-member-hangs.sh [rank] [pause|resume|probe]
#   rank    data parallel rank whose engine hangs (default 3)
#   action  pause prints paused_at and then SIGSTOPs the engine; resume SIGCONTs
#           it and prints resumed_at, for cleanup only; probe prints the process
#           tree and changes nothing
# Env: NAMESPACE, POD, KUBE_CONTEXT, KUBE_SERVER, KUBE_TLS_SERVER_NAME
set -eu
rank=${1:-3}
action=${2:-pause}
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

kubectl -n "$ns" exec -i "$pod" -c vllm -- /bin/sh -s -- "$rank" "$action" <<'REMOTE'
rank=$1
action=$2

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

api=$(find_rank "$rank") || { echo "no process serving rank $rank" >&2; exit 1; }

if [ "$action" = probe ]; then
  echo "rank $rank api server:"
  describe "$api"
  exit 0
fi

engine=
for c in $(children "$api"); do
  cmd=$(tr '\0' ' ' < /proc/$c/cmdline 2>/dev/null || true)
  case "$cmd" in
    *EngineCore*) engine=$c;;
  esac
done
if [ -z "$engine" ]; then
  echo "no EngineCore child under pid $api; using the server for rank $rank instead" >&2
  engine=$api
fi

case "$action" in
  pause)
    printf 'paused_at %s %s\n' "$(date +%s.%N)" "$(date -u +%FT%T.%NZ)"
    echo "stopping pid $engine (rank $rank engine)"
    kill -STOP "$engine"
    ;;
  resume)
    echo "resuming pid $engine (rank $rank engine)"
    kill -CONT "$engine"
    printf 'resumed_at %s %s\n' "$(date +%s.%N)" "$(date -u +%FT%T.%NZ)"
    ;;
  *)
    echo "unknown action $action; use pause, resume or probe" >&2
    exit 1
    ;;
esac
REMOTE
