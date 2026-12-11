# A transient fault, on a real cluster

Runs the "a transient fault" scenario from `docs/failures/transient-fault.md` against a live
LeaderWorkerSet: one rank's engine stalls past the CPU collective timeout, its peers report a fault, the
group pauses with no member terminal, and IRO retries with a reconfig that removes nobody. The run checks
that the same members serve again without a reset.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`.

## What the injection relies on

The engine is stalled with `SIGSTOP` on its EngineCore process, not killed, so its API server and `/health`
stay up. What that produces, measured on the test cluster on 2026-11-17 with two ranks:

| Time | What reports |
|---|---|
| stall | the stalled rank keeps reporting `healthy`, `/health` 200 |
| about 30s later, `--cpu-distributed-timeout-seconds` | the other ranks report `unhealthy`, `fault_info: RuntimeError`, `mask` naming the stalled peer |
| then | IRO enters `recovering` and waits for the stalled rank to detect the same fault |
| resume | the stalled rank detects the fault and reports `unhealthy` |
| then | IRO sends a `retry` reconfig with nothing removed or added, the group verifies, and the same members serve |

A stall shorter than the collective timeout produces no fault at all and IRO sees nothing, so the harness
does not sleep for a fixed time: it stalls the rank, waits for the journal to report `recovering`, and only
then resumes the rank. `PAUSE_TIMEOUT` bounds that wait.

The flap window is not exercised here. A second retry with no membership change inside `--ft-flap-window`
(2 minutes) resets the group instead of resending, which is the C6 defense and belongs to the kind tier;
this run checks the single fault.

## Prerequisites

- `hack/e2e/lws.yaml` is applied: one Pod, four ranks, DeepSeek-V2-Lite, TP=1/DP=4/EP=4 with 96
  redundant experts, `--all2all-backend nixl_ep`, `--cpu-distributed-timeout-seconds 30`,
  `restartPolicy: None`.
- The journal reports `phase=serving` with four admitted members and every rank reports `healthy`.
- The container start builds a shim and preloads it. NVSHMEM 3.4.5, which the image carries, leaves
  `ibv_ah_attr.static_rate` uninitialized when it creates a DCT, and `ibv_create_ah` fails with `EINVAL`; the
  shim zeroes that field. It hooks `dlsym` because NVSHMEM resolves `ibv_create_ah` through
  `dlopen("libibverbs.so.1")`. The image needs `gcc`.
- `hack/e2e/iro.yaml` is applied, which starts IRO with `--vllm-ranks-per-pod=4` and
  `--vllm-api-port=8000`.

## Usage

```sh
bash hack/e2e-transient-fault/run.sh     # stalls dp3
bash hack/e2e-transient-fault/run.sh 1   # stalls dp1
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
| `RECOVERY_TIMEOUT` | `300` | seconds to wait for the group to serve again after the resume |
| `PAUSE_TIMEOUT` | `120` | seconds to wait for the journal to report the fault while the rank is stalled |
| `LOAD_TOKENS` | `16384` | tokens per load request; `0` skips the load |
| `KILL_DELAY` | `6` | seconds between starting the load and the stall |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, load, stall, wait for the fault, resume, follow the journal, check the criteria, print the timings |
| `load.sh` | one long completion per rank, so no engine is between steps when the fault arrives |
| `inject-transient-fault.sh` | `pause` SIGSTOPs one rank's EngineCore and prints `paused_at`; `resume` SIGCONTs it and prints `resumed_at`; `probe` prints the process tree |

## Checks

| Check | Where it comes from |
|---|---|
| the group reports a fault while the rank is stalled, naming an unhealthy member | journal |
| exactly one reconfig starts, with nothing removed or added, reason `retry` | IRO log, `reconfig started` |
| no group reset is requested | IRO log, `group reset requested` |
| the group serves with four admitted members again, none excluded | journal |
| the same member IDs serve again | journal, before and after |
| the Pod keeps its UID and restart count | Pod object |
| every rank answers a completion | the ranks' own HTTP API |
| time to detect and time to recover | journal `since` against `paused_at` |

## Observed on the test cluster, 2026-11-17

One run with `LOAD_TOKENS=16384`, stalling dp3:

| Started | Detected | Recovered | Result |
|---|---|---|---|
| 12:38:05 | 30.72s | 41.72s | serving with the same 4 members, one retry reconfig, every check passed |

The journal goes `serving` to `recovering` at 12:38:36.06, naming dp0, dp1 and dp2 as `unhealthy:
RuntimeError mask=[0 0 0 0]` and "waiting for dp3 to detect it". The harness resumed dp3 at 12:38:45.23, one
second later IRO sent the retry, and the journal returned to `serving` with `admitted:4` at 12:38:47.06, no
excluded members. IRO logs one `reconfig started` at 12:38:46.07 with `remove=null add=null reason="retry
dp0@cfe5273029fb3bce (unhealthy: RuntimeError ...)"`, finishing `Succeeded` at 12:38:47.07 with "4 ranks
healthy". The Pod kept its UID and restart count, and the admitted member IDs are identical before and after.

The 30.72s to detect is the collective timeout: dp3 was stalled at 12:38:05.33 and the peers reported the
fault at 12:38:36.06. The stalled rank itself kept reporting `healthy` until it resumed.
