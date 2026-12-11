# The engine cannot recover in place, on a real cluster

Runs the "the engine cannot recover in place" scenario from `docs/failures/unrecoverable.md` against a live
LeaderWorkerSet: every rank's engine exits at once, no rank survives to plan over, the policy answers
`Unrecoverable`, and IRO resets the whole group without attempting a reconfig.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`.

## What the injection relies on

All four EngineCore processes are killed in one remote invocation and their API servers stay up
(`VLLM_KEEP_ALIVE_ON_ENGINE_DEATH=1`), so IRO can still read every rank as `dead`/`503`. With no survivor and
nothing waiting, the policy returns `Unrecoverable` with the reason `no rank survives: ...`, and `recover`
takes the reset branch straight away: no diagnosis deadline, no reconfig, no per-Pod reset.

The reset deletes the leader Pod, so the group comes back as a new identity and takes the usual startup time.

## Prerequisites

- `hack/e2e/lws.yaml` is applied: one Pod, four ranks, DeepSeek-V2-Lite, TP=1/DP=4/EP=4 with 96
  redundant experts, `--all2all-backend nixl_ep`, `--cpu-distributed-timeout-seconds 30`,
  `restartPolicy: None`.
- `hack/e2e/iro.yaml` is applied with the default `--ft-capacity-restore=reset-pod`.
- The journal reports `phase=serving` with four admitted members and every rank reports `healthy`.
- The container start builds a shim and preloads it. NVSHMEM 3.4.5, which the image carries, leaves
  `ibv_ah_attr.static_rate` uninitialized when it creates a DCT, and `ibv_create_ah` fails with `EINVAL`; the
  shim zeroes that field. It hooks `dlsym` because NVSHMEM resolves `ibv_create_ah` through
  `dlopen("libibverbs.so.1")`. The image needs `gcc`.

## Usage

```sh
bash hack/e2e-unrecoverable/run.sh
```

No rank argument: every rank is killed, which is the condition the page describes.

| Variable | Default | Meaning |
|---|---|---|
| `NAMESPACE` | required | namespace of the LWS and the journal |
| `POD` | `dsv2lite-0` | Pod holding the ranks |
| `CONTAINER` | `vllm` | container holding the ranks |
| `RANKS` | `4` | members in the group |
| `APIPORT` | `8000` | first rank's port; rank `i` listens on this port plus `i` |
| `STATE_CM` | `dsv2lite-ft-state` | journal ConfigMap |
| `MODEL` | `deepseek-ai/DeepSeek-V2-Lite` | model name for completions |
| `IRO_DEPLOY` | `iro` | deployment whose log holds the reconfigs |
| `IRO_NAMESPACE` | `NAMESPACE` | namespace of that deployment |
| `RESET_TIMEOUT` | `120` | seconds to wait for the reset after the kill |
| `RECOVERY_TIMEOUT` | `900` | seconds to wait for the new group to serve |
| `LOAD_TOKENS` | `16384` | tokens per load request; `0` skips the load |
| `KILL_DELAY` | `6` | seconds between starting the load and the kill |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, load, kill every rank, follow the journal to the reset and to the new group, check the criteria, print the timings |
| `load.sh` | one long completion per rank, so no engine is between steps when the fault arrives |
| `inject-unrecoverable.sh` | SIGKILLs every rank's EngineCore in one exec and leaves the API servers up; prints `killed_at` once |

## Checks

| Check | Where it comes from |
|---|---|
| no reconfig is sent | IRO log, `reconfig started` |
| exactly one group reset, reason `unrecoverable` | IRO log, `group reset requested` |
| no per-Pod reset is requested | IRO log, `pod reset requested` |
| the journal leaves serving for `starting` with an `unrecoverable` reason | journal |
| the new group serves with four admitted members | journal |
| the Pod was replaced and every admitted member is new | Pod object, journal |
| every rank answers a completion | the ranks' own HTTP API |
| time to the reset and time to serve again | journal `since` against `killed_at` |

## Observed on the test cluster, 2026-11-18

One run with `LOAD_TOKENS=16384`, killing every rank:

| Started | Reset | Serving again | Result |
|---|---|---|---|
| 08:33:09 | 1.09s | 242s | no reconfig, one reset for `unrecoverable`, every check passed |

The journal goes straight from `serving` to `starting` with "unrecoverable: no rank survives:
dp0@2e3cf1616f64bae6, dp1@2e3cf1616f64bae6, dp2@2e3cf1616f64bae6, dp3@2e3cf1616f64bae6" at 08:33:10.76,
1.09s after the kill and before any collective timeout. IRO logged no `reconfig started`, one
`group reset requested` with `reason="unrecoverable"`, and no `pod reset requested`. The replacement Pod came
back with a new UID and four new members, serving at 08:37:11.76.

The 1.09s is the next controller step after the kill: every rank was readable as dead, so the policy had no
survivor to wait for and no reconfig to build. The 242s is the replacement Pod's model load.
