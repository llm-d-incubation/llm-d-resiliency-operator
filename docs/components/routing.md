# Routing

How IRO keeps a rank out of traffic without calling the router. The traffic router is the llm-d
EndpointPicker (EPP); its configuration ships in `deploy/kubernetes/epp-config.yaml`.

## What it does

The EPP sends a request to one endpoint, where an endpoint is a Pod IP and a serving port. IRO decides which
of those ports may take traffic and writes the decision into the Pod's `llm-d.ai/active-ports` annotation.
The EPP does the routing.

Two signals cover the two kinds of unavailability:

| Kind | Journal state | Routing signal |
|---|---|---|
| temporarily unavailable: dead, unreachable or rebuilding | `Admitted` | the port stays active; the EPP filters the endpoint with its native health metric |
| permanently unavailable | `Excluded` or `Rejected` | the port leaves the annotation; the EPP deletes the endpoint |

A member becomes `Excluded` when a reconfig removes it, and `Rejected` when it cannot join or capacity gives
up on it. Neither state changes until the next group.

## Why the split

An endpoint that stays in the pool keeps its KV-cache index state in the EPP. An admitted rank that is merely
unhealthy keeps that state, and the native health metric hides it until it serves again. Removing the endpoint
would clear the router's knowledge of the blocks the rank still holds, so a request that could reuse a prefix
would recompute it.

A member that leaves the group cannot come back with its old KV cache, so deleting the endpoint costs nothing
and prevents traffic from reaching a rank outside the group.

## What it talks to

| With | Direction | What |
|---|---|---|
| [Workload](workloads/index.md) | IRO → workload | `Discover` reports each Pod's annotation; `SetActivePorts` writes the admitted ports of one Pod |
| Pod | workload → Kubernetes | the `llm-d.ai/active-ports` annotation, a sorted comma-separated port list |
| EPP | reads | the annotation, and each endpoint's `/metrics` |
| Engine runtime | exposes | the per-rank native health metric |

The controller does not call the EPP. It computes the ports from the journal and the engine's observation, and
calls the workload after a poll that saves the record, when a Pod's ports differ from the annotation `Discover`
reported. See [controller: every poll](controller.md#every-poll).

## When it runs

| Poll result | Active ports |
|---|---|
| `starting`, no member admitted yet | empty for every Pod |
| `serving` or `recovering`, all members admitted | every member's port |
| a member is `Excluded` or `Rejected` | its port is removed; the other ports stay |
| a member is admitted but unhealthy or unreadable | its port stays; native health filters it |
| a Pod is `Terminating` or its record is `Removing` | no write; the Pod is going |
| dry run | no write |

The controller skips a Pod whose reported annotation already matches, and the workload writes only when the
value changes. A Pod whose UID no longer matches the call is left alone.

## The EPP configuration

`deploy/kubernetes/epp-config.yaml` defines one filter and two scorers:

- `native_health`, read from the engine's `vllm:engine_healthy` metric, must equal `1`. An endpoint with no
  sample, or an explicit `0`, fails the filter; a missing metric or a failed scrape after a healthy sample is
  the [known limitation](#known-limitation).
- The queue and KV-cache-utilization scorers pick among the endpoints that pass.
- An empty candidate set fails the request.

The deployment must satisfy three prerequisites:

1. The vLLM image exposes `vllm:engine_healthy` on every per-rank API server. The pinned e2e image
   (`913fccd`) does not; the metric comes from vLLM PR #55915.
2. The InferencePool target ports include every per-rank API port. An endpoint is a Pod IP plus a port, and a
   missing port hides that rank from the EPP.
3. The EPP runs with experimental plugins enabled, and the Pod template sets `llm-d.ai/active-ports: ""`.
   A new Pod then starts with no endpoints until IRO admits its members.

### Known limitation

Router v1.0.0's `endpoint-attribute-filter` reads the last valid `ScalarMetricValue`. The core-metrics
extractor keeps that value when a later scrape omits `vllm:engine_healthy`, returns a non-finite value, or
fails; a missing metric records an extraction error but does not clear the attribute. An endpoint that
reported `1` and then stops reporting the metric, or whose scrape fails, therefore stays eligible. The filter
fails closed only when the attribute was never sampled or is an explicit `0`; it cannot detect a stale cached
value.

The extractor records the time of the last valid sample in `ScalarSample`, and `ScalarSample.FreshWithin` can
check it. Closing the gap needs a filter that reads the sample instead of the cached attribute value, or an
extractor that clears the attribute when the metric is missing. Until the router has one, the engine should
report `0` for a known unhealthy state rather than omitting the metric.

## API reference

### Annotation

```yaml
llm-d.ai/active-ports: "8000,8001,8003"
llm-d.ai/active-ports: ""
```

The value is a sorted, comma-separated list of serving ports. An empty string closes the Pod; an absent
annotation means every port. IRO always writes the annotation explicitly.

### Metric

```text
vllm:engine_healthy{engine="<rank>"} 1
```

`1` means the engine is healthy, `0` means it is not. The EPP maps it to the `native_health` endpoint
attribute and keeps only endpoints whose value is `1`. The metric is absent when fault tolerance is disabled
or the engine has no known status; a missing metric or failed scrape after a healthy sample is the
[known limitation](#known-limitation).
