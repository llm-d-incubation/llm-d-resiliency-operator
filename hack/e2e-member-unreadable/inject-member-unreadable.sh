#!/bin/sh
# Make one rank's API stop answering without stopping its engine: SIGSTOP the
# rank's own `vllm serve` process. Its EngineCore child keeps running and keeps
# taking part in the data parallel collectives, so the peers stay healthy while
# IRO cannot read this rank.
#
# Usage: inject-member-unreadable.sh [rank] [pause|resume|probe]
#   rank    data parallel rank whose API stops answering (default 3)
#   action  pause prints paused_at and then SIGSTOPs the server; resume SIGCONTs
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

case "$action" in
  probe)
    echo "rank $rank api server:"
    describe "$api"
    ;;
  pause)
    printf 'paused_at %s %s\n' "$(date +%s.%N)" "$(date -u +%FT%T.%NZ)"
    echo "stopping server pid $api (rank $rank)"
    kill -STOP "$api"
    ;;
  resume)
    echo "resuming server pid $api (rank $rank)"
    kill -CONT "$api"
    printf 'resumed_at %s %s\n' "$(date +%s.%N)" "$(date -u +%FT%T.%NZ)"
    ;;
  *)
    echo "unknown action $action; use pause, resume or probe" >&2
    exit 1
    ;;
esac
REMOTE
