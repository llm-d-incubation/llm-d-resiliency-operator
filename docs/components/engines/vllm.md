# vLLM engine

How vLLM implements the [engine contract](index.md), on top of the vLLM fault tolerance API
from [vllm-project/vllm#46370](https://github.com/vllm-project/vllm/pull/46370). Code: `internal/engine/vllm`.

## What vLLM gives

Each data parallel rank runs its own API server (external load balancing, `--data-parallel-size-local 1`).
On `--enable-fault-tolerance`, a rank that hits a fault stops serving and waits for an instruction:

![A vLLM rank's fault-tolerance states](../../figures/vllm-states.svg)

| Endpoint | Use |
|---|---|
| `GET /v1/fault_tolerance/status` | `status`, `fault_info`, `mask`, and for the last instruction `ft_state`, `last_ft_request_id`, `ft_error` |
| `POST /v1/fault_tolerance/apply` | `retry`, `scale_down`, or experimental `scale_up`. HTTP 202 means queued, and the result, including a refusal, shows in the status |
| `GET /health` | `503` once the engine process is gone |

Rules that shape the driver:

- Retry and removal require an unhealthy rank. Experimental scale-up requires healthy survivors.
- Every alive rank must get the same `request_id` within 10 seconds, or the reconfig fails.
- `scale_down` keeps the original rank numbers. Removing the lowest alive rank also moves the store it
  hosts, so the request carries the next lowest rank's address and a port.
- A failed `scale_down` is final: the ranks report `dead`.
- The status is cached by the API server. If the engine process is killed, it can still say `healthy`;
  `/health` is what notices.

## Driver

| Contract | vLLM |
|---|---|
| Members per Pod | `--vllm-ranks-per-pod` ranks; rank `i` of Pod `Index` is `dp<Index × ranks + i>` on port `--vllm-api-port + i` |
| `Observe` | status and `/health` of every rank of every Pod that has an IP and is not terminating |
| `Serving` | status `healthy` and `/health` 200 |
| `Terminal` | engine status `dead` or `/health` 503. An exited launcher child alone leaves the engine unreadable |
| `Joinable` | matching standby launcher for the original DP size and slot |
| `Unknown` | the API does not answer, or answers for another rank. If IRO can read no admitted rank, it waits with its deadlines paused and resets the group after `--ft-unseen-timeout`; if it can read some, the unknown ranks are a fault. |
| `Probe` | one short completion to each serving rank, so idle peers run a step and notice a dead rank |
| `Apply` | `retry` for unchanged membership, `scale_down` with `removed_dp_ranks` for removal, and experimental `scale_up` for admission; `request_id` is the reconfig ID. Refused before anything is sent when a participant cannot be reached or a removed rank is not terminal in the observation. A lost rank needs no address: its number comes from its name. |
| Store host | when the reconfig removes the lowest alive rank: `dp_master_ip` of the lowest participant and `--vllm-store-port` plus its rank, so a second move inside one Pod does not reuse the port the previous host still holds. Ports from `--vllm-store-port` up to it plus the group size must be free. |
| `Verify` | an 8-token completion on each member; the error names every rank that failed |
| `Grow` | opt-in with the experimental FT scale-up API and a standby launcher |
| Same reconfig sent twice | retry and removal: `Progress` never says `NotStarted`, so IRO never resends. The experimental growth path reconciles missing deliveries under the saved request ID. |

Probe and Verify use ordinary completion requests and count toward vLLM request and token metrics.
The API provides no option to exclude them; dashboards and traffic accounting must allow for this traffic.
Verify sets `ignore_eos` and requires 8 completion tokens, including tokens hidden from the response text.

## Policy

| Admitted ranks | Plan |
|---|---|
| all serving | `Healthy`, or `Change` to admit a complete set of standby replacements during restoration |
| none left alive | `Unrecoverable` |
| one unknown, `diagnosing`, or running an instruction | `Wait` |
| some faulted, some still `healthy` | `Wait`: vLLM rejects instructions until every survivor reports `unhealthy` |
| some terminal, every survivor `unhealthy` | `Change`: remove the terminal ranks |
| none terminal, all `unhealthy` | `Change`: retry |

A rank that stays `healthy` while its peers fault (stuck in a collective) never accepts an instruction.
The plan stays `Wait` and the diagnosis deadline resets the group.

| During a reconfig | Progress |
|---|---|
| a participant is terminal | `Failed`, scope `Group` |
| `ft_state` is `failed` for this reconfig | `Failed`, scope `Group` |
| a participant runs another `request_id` | `Failed`, scope `Group` |
| a participant is `unhealthy` with no `request_id`: it finished the reconfig and faulted after it, or never got it | `Failed`, scope `Group` |
| every participant serving | `Succeeded` |
| growth has pending deliveries and identities match | `DispatchPending` under the original ID |
| growth completes on all survivors and each joiner serves under the matching launch ID | `Succeeded` |
| otherwise | `Running` |
| `NotStarted` | never. On the original retry/removal API the status drops `last_ft_request_id` at the next state report, so a reconfig never sent looks like one that finished before a new fault. A new leader that finds an unsent reconfig fails it, and the group is reset. |

## Experimental full-capacity restoration

The experiment uses the external-load-balancing FT scale-up implementation at
[vLLM 86e28a7](https://github.com/vllm-project/vllm/pull/68379). Configure `nixl_ep`, elastic EP, expert
redundancy sufficient for the shrink, and `--elastic-ep-max-dp-size` at least as large as the original DP
size. Use `--ft-capacity-restore=reset-pod` and an LWS with restart policy `None`.

The authenticated launcher owns every vLLM rank in its Pod. Its `GET /ranks/<rank>` response reports
`pod_uid`, numeric `rank`, original `size`, `local_dp_size` from its launch configuration, `state`
(`standby`, `started` or `dead`) and `request_id`. Roll out this launcher before enabling scale-up. IRO
requires `local_dp_size: 1` for initial admission and for each replacement. Tensor-parallel workers of the
same rank count as one DP rank. A launcher that omits the field cannot establish the Pod's layout.
A standby rank has an empty request ID. Once all missing original slots are available, IRO sends
`scale_up` and `new_data_parallel_size` to the healthy survivors. It then posts the same request ID, the
replacement Pod UID, survivor master IP and DP RPC port to each launcher. The launcher starts its assigned
rank with `VLLM_ELASTIC_EP_SCALE_UP_LAUNCH=1`. Repeating an identical launch request returns HTTP 202.
Conflicting requests are refused. The endpoint uses the same Bearer key and transport settings as vLLM.

IRO waits for completion under the matching FT request ID on every survivor and the matching launch ID on
every serving replacement. It then verifies inference on the restored membership. A stalled or failed
distributed commit can require a full-group reset. Multiple failed worker
slots need standby candidates together.
The fixture bootstraps initial Pods explicitly, including after a whole-group reset. Set
`--ft-growth-timeout` for the expected model load and distributed commit time. A healthy survivor can serve
while a replacement prepares, and EEP may pause requests during commit. The pinned FT implementation
serializes duplicate requests and caches the last successful request and its ID.

## Flags

| Flag | Default |
|---|---|
| `--vllm-api-key-file` | unset; file containing the API key, read at startup |
| `--vllm-https` | false; enable TLS with certificate verification |
| `--vllm-ca-file` | unset; PEM CA bundle added to system roots, requires HTTPS |
| `--vllm-api-port` | 8000 |
| `--vllm-ranks-per-pod` | 1 |
| `--vllm-store-port` | 29600 |
| `--vllm-ft-scale-up-size` | 0 disables growth. Set to the original DP size for restoration. |
| `--vllm-ft-launcher-port` | 9256 |
| `--vllm-dp-rpc-port` | 13345, must match the initial launch |
| `--vllm-timeout` | 5s per status, health or apply request |

## Deploying vLLM for IRO

For vLLM with `--api-key`, mount the key as a Secret file and pass its path with
`--vllm-api-key-file`. IRO sends a Bearer header on every request. Restart IRO after changing the key.
For TLS, set `--vllm-https` and optionally `--vllm-ca-file` for a private CA.
The server certificate must cover the Pod IP used by IRO.

- After `scale_down`, a removed rank stays dead. With growth disabled the group stays reduced. With growth enabled
  IRO can replace the Pod once every member on it has been excluded.
- Set `VLLM_KEEP_ALIVE_ON_ENGINE_DEATH=1`. Otherwise the API server exits with its engine and its container
  restarts: under `RecreateGroupOnPodRestart` the workload recreates the whole group and IRO never gets to
  shrink it; under `None` IRO removes the rank only once the restart changes its Pod's identity, and the
  restarted rank cannot rejoin.
- No liveness probe on vLLM containers. A probe on the status or on a completion fails on every rank paused
  for recovery, and the restart loses that rank: under `RecreateGroupOnPodRestart` the group is recreated;
  under `None` the rank is removed with the dead one, or the reconfig in flight fails and the group is reset.
  A replacement joins through the standby protocol above. Under `None`, `GET /health` is the
  only safe target: it stays 200 while a rank is paused and turns 503 only when the engine process is gone.
- With sidecars in the Pod, name the vLLM container in `--lws-engine-containers`, and point
  `--vllm-api-port` at vLLM's own port, not a proxy's.
- `/health` stays 200 for a rank that is `dead` while its engine process lives, so a `/health` readiness
  probe keeps sending traffic to it, and it answers 503. Readiness that routes well checks the status
  endpoint for `healthy`.
- `engine_recovery_timeout_sec` must leave room for detection plus IRO's diagnosis deadline.
- `scale_down` needs EPLB with redundant experts and an all2all backend with timeouts
  (`nixl_ep` or `deepep_low_latency`).
- Size the redundant experts for the ranks you want to lose in place: the survivors' slots must hold every
  logical expert. With E experts, R redundant and N ranks, losing k ranks needs (N - k)(E + R)/N >= E.
  Otherwise the reconfig fails ("no redundant slot for missing expert") and the group is reset.
- `nixl_ep` from NIXL 1.4 on uses GPU-initiated RDMA across Pods. Restrict `UCX_NET_DEVICES` to the RDMA
  devices the Pod can use for GPU memory, and make sure the nodes support it; within one Pod it runs over NVLink.

## Known engine issues

Found with vllm#46370 (`384ba19`, then `fcfbd37`) on two setups: 4 H200 Pods of one rank each over InfiniBand
(DeepSeek-V2-Lite, `nixl_ep` from NIXL 1.3.2), and one Pod of 4 H100 ranks over NVLink (Qwen3-30B-A3B,
NIXL 1.3.2 and 1.5.0).

| Issue | What IRO does |
|---|---|
| With NIXL before 1.4, removing the highest rank succeeds, then the next step fails `x.size(1) == active_rank_bound * num_max_dispatch_tokens_per_rank` in `nixl_ep`. NIXL 1.5.0, which vLLM pins, removes it in place. For NIXL 1.3, `Etelis/vllm` branch `ft-nixl-ep-highest-rank` trims the expert output to the dispatched slots. | `Progress` fails the reconfig on the new fault and the group is reset |
| A Pod that disappears (not just its processes) can wedge the survivors: their next step fails on a Gloo connection reset, but the `nixl_ep` fault of the step in flight is never raised, so the EngineCore never learns of it and blocks on the shared-memory broadcast with status `healthy`. Seen in 1 of 2 Pod deletions at `384ba19`, none of 11 at `fcfbd37`. | the plan waits; the diagnosis deadline resets the group |
| The DP coordinator (rank 0) dying goes unnoticed under load; the first request after an idle period faults the group | the probe wakes the idle rank, then a retry; a second one within `FlapWindow` resets the group |
| NIXL 1.4 and later fail across Pods on nodes without GPU-initiated RDMA: `invalid memh` on unusable devices, then `lane not found` | none: the group does not start |
