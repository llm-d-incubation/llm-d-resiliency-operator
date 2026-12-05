#!/bin/sh
# One long completion per rank, so every engine is inside a data parallel step
# when the fault arrives. Short requests finish between steps and leave a rank
# idle, which is the state that never notices a dead peer.
#
# Usage: load.sh "0 1 2 3" [max_tokens]
# Env: NAMESPACE, POD, CONTAINER, APIPORT, MODEL, LOAD_MAX_TIME, KUBE_CONTEXT
set -eu
ranks=${1:-0 1 2 3}
tokens=${2:-16384}
ns=${NAMESPACE:?set NAMESPACE}
pod=${POD:-dsv2lite-0}
container=${CONTAINER:-vllm}
first=${APIPORT:-8000}
model=${MODEL:-deepseek-ai/DeepSeek-V2-Lite}
max_time=${LOAD_MAX_TIME:-120}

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

kubectl -n "$ns" exec -i "$pod" -c "$container" -- /bin/sh -s -- \
  "$ranks" "$tokens" "$first" "$model" "$max_time" <<'REMOTE'
ranks=$1
tokens=$2
first=$3
model=$4
max_time=$5
for r in $ranks; do
  (
    curl -s -m "$max_time" "http://127.0.0.1:$((first + r))/v1/completions" \
      -H 'Content-Type: application/json' \
      -d "{\"model\":\"$model\",\"prompt\":\"Write a long story about the sea.\",\"max_tokens\":$tokens,\"temperature\":0,\"ignore_eos\":true}" \
      -o /dev/null -w "load dp$r http=%{http_code} t=%{time_total}\n"
  ) &
done
wait
REMOTE
