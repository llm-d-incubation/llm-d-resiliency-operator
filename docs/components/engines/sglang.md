# SGLang engine

How SGLang implements the [engine contract](index.md), on top of the SGLang fault tolerance API from
[sgl-project/sglang#40078](https://github.com/sgl-project/sglang/pull/40078), which is not merged yet.
Code: `internal/engine/sglang`. Select it with `--engine=sglang`.

## What SGLang gives

One SGLang server runs every data parallel rank of the group, across Pods with `--nnodes` and `--node-rank`.
Only the first Pod serves HTTP. On `--enable-fault-tolerance`, a central FT manager on that Pod tracks every DP
rank and pauses admission when one faults (`--fault-tolerance-on-error-strategy pause`, the default).

| Endpoint | Use |
|---|---|
| `GET /v1/fault_tolerance/status` | each DP rank's `status`: `healthy`, `unhealthy`, `unreachable` or `dead`, and for the last accepted instruction `last_ft_request_id`, `ft_state` (`recovering` or `failed`) and `ft_error` |
| `POST /v1/fault_tolerance/apply` | `retry` or `scale_down` with `removed_dp_ranks`, for every rank at once; `202` means accepted |

Rules that shape the driver:

- An instruction fails unless a rank is `unhealthy` or its process is gone.
- `scale_down` fails unless every remaining rank is `unhealthy`, that is paused. A rank pauses when a step fails,
  for example on a collective with the dead peer.
- `scale_down` first runs a prepare step on the remaining ranks. If it times out, the instruction fails with
  `scale_down_prepare_timeout` and the server keeps running. A timeout after it stops the server.
- While an instruction runs, SGLang answers `202` to a new one but drops it.
- A rank is `unreachable` when the watchdog of its node stops reporting.
- A rank removed by `scale_down` reports `dead`.

## Driver

| Contract | SGLang |
|---|---|
| Members per Pod | `--sglang-ranks-per-pod` ranks; rank `i` of Pod `Index` is `dp<Index × ranks + i>` |
| `Observe` | one status read from the first Pod on `--sglang-api-port` |
| `Serving` | status `healthy` |
| `Terminal` | status `dead` |
| `Unknown` | status `unreachable`, or the first Pod is not running or does not answer, so every member is unknown |
| `Probe` | one short completion, so the ranks run a step and notice a dead peer |
| `Apply` | one request for all participants: `retry` when nothing is removed, else `scale_down`; `request_id` is the reconfig ID. Not sent again when the status already shows that ID. |
| `Verify` | one completion per member, routed to it with `routed_dp_rank` |
| Capabilities | `Grow: false`. SGLang re-admits a removed rank by itself once a replacement process joins; IRO does not drive that yet. |

## Policy

| Observation | Plan |
|---|---|
| every admitted rank healthy | `Healthy` |
| a rank unknown | `Wait` |
| no rank survives | `Unrecoverable` |
| a rank dead and a survivor healthy | `Wait` for the survivors to pause |
| a rank dead and every survivor unhealthy | `Change`: `scale_down` the dead ranks |
| a rank unhealthy, none dead | `Change`: `retry` |

`Progress` is `Running` until the status shows the reconfig's ID and `ft_state` is no longer `recovering`, then
`Failed` if `ft_state` is `failed` or a participant is not healthy, else `Succeeded`.

## Not supported yet

- The first Pod failing: every member becomes unknown and IRO resets the group after `--ft-unseen-timeout`.
- API keys and HTTPS.
