# Member dies, on a real cluster

Runs the "a member dies" scenario from `docs/failures/member-dies.md` against a live LeaderWorkerSet: one
rank's engine process is killed while every rank is generating, and the run checks that IRO removes that rank
in one reconfig, verifies the survivors, and keeps serving without resetting the Pod or the group.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`.

## Prerequisites

- `hack/e2e/lws.yaml` is applied: one Pod, four ranks, DeepSeek-V2-Lite, TP=1/DP=4/EP=4 with 32
  redundant experts, `--all2all-backend nixl_ep`, `--cpu-distributed-timeout-seconds 30`,
  `restartPolicy: None`.
- The container start builds a shim and preloads it. NVSHMEM 3.4.5, which the image carries, leaves
  `ibv_ah_attr.static_rate` uninitialized when it creates a DCT, and `ibv_create_ah` fails with `EINVAL`; the
  shim zeroes that field. It hooks `dlsym` because NVSHMEM resolves `ibv_create_ah` through
  `dlopen("libibverbs.so.1")`. The image needs `gcc`.
- `hack/e2e/iro.yaml` is applied, which starts IRO with `--vllm-ranks-per-pod=4` and
  `--vllm-api-port=8000`.
- The journal reports `phase=serving` with four admitted members. The group takes about five minutes to come
  up after a Pod recreation; `run.sh` refuses to start before that.

## Usage

```sh
bash hack/e2e-member-dies/run.sh      # kills dp2
bash hack/e2e-member-dies/run.sh 1    # kills dp1
```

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
| `RECOVERY_TIMEOUT` | `300` | seconds to wait for the group to serve with three members |
| `LOAD_TOKENS` | `16384` | tokens per load request; `0` skips the load |
| `KILL_DELAY` | `6` | seconds between starting the load and the kill |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, load, kill, follow the journal, check the criteria, print the timings |
| `load.sh` | one long completion per rank, so no engine is between steps when the fault arrives |
| `inject-member-dies.sh` | SIGKILLs one rank's EngineCore and leaves its API server up; prints `killed_at` |

`load.sh` is what makes the scenario reproducible. An idle rank does not run a data parallel step, so it never
observes the dead peer; a short request can finish in the gap before the kill.

## Checks

| Check | Where it comes from |
|---|---|
| the group reaches `serving` with three admitted members | journal |
| exactly one reconfig starts, removes `dp<rank>`, adds nothing | IRO log, `reconfig started` |
| no group reset is requested | IRO log, `group reset requested` |
| the Pod keeps its UID and restart count | Pod object |
| the dead member ends `rejected`, or `excluded` while its Pod holds admitted members | journal |
| every surviving rank answers a completion | the ranks' own HTTP API |
| time to detect and time to recover | journal `since` against `killed_at` |

The dead member ends `excluded` in this shape because all four ranks share one Pod: IRO resets a Pod only when
every member in it is excluded, and here three are admitted. `rejected` is the state in the per-rank Pod shape
the flow tests use.

## Observed on the test cluster, 2026-11-11

Both runs on 2026-11-11 use `LOAD_TOKENS=8192` and kill dp2:

| Started | Detected | Recovered | Result |
|---|---|---|---|
| 12:11:27 | 0.45s | 38.45s | serving with 3 members, one reconfig |
| 12:22:45 | 0.32s | 39.32s | serving with 3 members, one reconfig, every check passed |

The journal in both runs goes `serving` then `recovering` with the dead member named, then `remove dead
dp2@<uid>` about 34s after the kill, then `serving` with `admitted:3, excluded:1`. IRO's log puts `reconfig
started` 30.5s after the kill in the 12:11 run and 30.3s in the 12:22 run; the journal reaches `serving` at
38.45s and 39.32s.

The reconfig starts when the survivors leave the CPU gloo all-reduce. That collective has no timeout by
default: the survivors wait indefinitely, the fault stays unreported, and IRO reaches its 75s diagnosis
deadline and resets the group. `--cpu-distributed-timeout-seconds 30` raises the fault at 30s, which leaves
45s of the diagnosis deadline and 90s of the engine's 120s `engine_recovery_timeout_sec` for the reconfig and
the verification.

Time to detect is the journal's `since` at entry into `recovering` minus `killed_at`; time to recover is its
`since` at the next `serving` with three admitted members minus `killed_at`.

In the 12:11 run the two log checks for `remove=["dp<rank>@` and `add=(null|[])` found no match in IRO's log;
the journal checks and the serving checks passed, and the 12:22 run matched both patterns.
