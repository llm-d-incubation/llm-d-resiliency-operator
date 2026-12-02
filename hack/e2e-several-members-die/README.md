# Several members die at once, on a real cluster

Runs the "several members die at once" scenario from `docs/failures/several-members-die.md` against a live
LeaderWorkerSet: two ranks' engine processes are killed in one event while every rank is generating, and the
run checks that IRO removes both in a single reconfig, verifies the survivors, and keeps serving without
resetting the Pod or the group.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`.

## Prerequisites

- `hack/e2e/lws.yaml` is applied: one Pod, four ranks, DeepSeek-V2-Lite, TP=1/DP=4/EP=4 with 96
  redundant experts, `--all2all-backend nixl_ep`, `--cpu-distributed-timeout-seconds 30`,
  `restartPolicy: None`.
- The expert slots have to cover every logical expert after both deaths: `(4-2)*(64+96)/4 = 80 >= 64`.
  With 32 redundant experts the survivors hold `(4-2)*(64+32)/4 = 48` slots, the scale-down cannot place
  every expert, and IRO resets the group instead, which is not the ending this scenario describes.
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
bash hack/e2e-several-members-die/run.sh        # kills dp1 and dp2
bash hack/e2e-several-members-die/run.sh "2 3"  # kills dp2 and dp3
```

The default pair leaves dp0, the DP coordinator that hosts the store, running, so the run exercises removal
alone. A pair that includes dp0 moves the store to the lowest surviving rank in the same reconfig, and the run
then also checks that the new host listens on its store port.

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
| `RECOVERY_TIMEOUT` | `300` | seconds to wait for the group to serve with two members |
| `LOAD_TOKENS` | `16384` | tokens per load request; `0` skips the load |
| `KILL_DELAY` | `6` | seconds between starting the load and the kill |
| `STORE_PORT` | `29600` | first FT store port, matching IRO's `--vllm-store-port`; rank `i` listens on this port plus `i` |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, load, kill, follow the journal, check the criteria, print the timings |
| `load.sh` | one long completion per rank, so no engine is between steps when the fault arrives |
| `inject-several-members-die.sh` | SIGKILLs both ranks' EngineCores in one exec and leaves their API servers up; prints `killed_at` once for the pair |

`load.sh` is what makes the scenario reproducible. An idle rank does not run a data parallel step, so it never
observes the dead peers; a short request can finish in the gap before the kill.

## Checks

| Check | Where it comes from |
|---|---|
| the group reaches `serving` with two admitted members | journal |
| exactly one reconfig starts, and it removes both ranks, adding nothing | IRO log, `reconfig started` |
| no group reset is requested | IRO log, `group reset requested` |
| the Pod keeps its UID and restart count | Pod object |
| both dead members end `rejected`, or `excluded` while their Pod holds admitted members | journal |
| every surviving rank answers a completion | the ranks' own HTTP API |
| when the pair includes dp0, the store listens on `STORE_PORT` plus the lowest surviving rank | `/proc/net/tcp` inside the Pod |
| time to detect and time to recover | journal `since` against `killed_at` |

The dead members end `excluded` in this shape because all four ranks share one Pod: IRO resets a Pod only when
every member in it is excluded, and here two are admitted. That also means the group stays at two members
instead of returning to four, since vLLM cannot grow, so this run checks the shrink rather than the capacity
restore.

## Observed on the test cluster, 2026-11-17

Two runs with `LOAD_TOKENS=16384`, each starting from a full four-member group:

| Killed | Started | Detected | Recovered | Result |
|---|---|---|---|---|
| dp1, dp2 | 09:02:51 | 0.30s | 18.30s | serving with 2 members, one reconfig, every check passed |
| dp0, dp3 | 11:55:19 | 0.83s | 6.83s | serving with 2 members, one reconfig, store on dp1:29601, every check passed |

In both runs the journal goes `serving` to `recovering` naming both members as `engine process exited`, then
`serving` with `admitted:2,excluded:2`. IRO logs one `reconfig started` with both ranks in `remove` and
`add=null` (09:02:57.10 and 11:55:25.09) and no `group reset requested`. The reconfigs finish 13.0s and 1.0s
after they start.

Both deaths arrive through the engine process exit, so detection takes under a second and the reconfig starts
about five seconds after the kill. The member-dies runs from 2026-11-11 instead waited 30s for the survivors to
leave the CPU gloo all-reduce, which is what `--cpu-distributed-timeout-seconds 30` bounds.

The second pair removes the store host, so that reconfig also carries the new address and the survivors rebuild
their store on dp1 at port 29601; the store check reads the listener from `/proc/net/tcp` inside the Pod. The
first pair leaves the store where startup put it, so a run that moves it has to include dp0.

Each run leaves the group at two admitted members. The next run needs a Pod recreation, which starts a new group
and a new journal identity.
