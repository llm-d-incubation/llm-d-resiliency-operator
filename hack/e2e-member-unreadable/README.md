# A member cannot be read, on a real cluster

Runs the "a member cannot be read" scenario from `docs/failures/member-unreadable.md` against a live
LeaderWorkerSet: one rank's API stops answering while its engine keeps running, and the run checks that IRO
treats the rank as a fault, never sends a plan that names it, and resets the group at the diagnosis deadline.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`.

## What the injection relies on

The rank's own `vllm serve` process is stopped with `SIGSTOP`, so its status and health endpoints stop
answering while its EngineCore child keeps running and keeps taking part in the data parallel collectives.
IRO reads the rank as unreachable and the other three keep reporting `healthy`, which is the "unknown member
next to readable ones" state.

No load is sent for this scenario. A generation in flight would leave the engine producing tokens for a
server that cannot read them, and the engine would eventually block on that output path, which turns the
scenario into a hang. With the engines idle, the only fault is the unreadable API.

IRO never builds a reconfig here: a plan that names an unknown participant is not sent, and with a healthy
rank present the policy waits. The diagnosis deadline then takes the group down.

## Prerequisites

- `hack/e2e/lws.yaml` is applied: one Pod, four ranks, DeepSeek-V2-Lite, TP=1/DP=4/EP=4 with 96
  redundant experts, `--all2all-backend nixl_ep`, `--cpu-distributed-timeout-seconds 30`,
  `restartPolicy: None`.
- The journal reports `phase=serving` with four admitted members and every rank reports `healthy`.
- Room for the reset: the reset deletes the leader Pod, so the group comes back as a new identity and takes
  the usual startup time.
- The container start builds a shim and preloads it. NVSHMEM 3.4.5, which the image carries, leaves
  `ibv_ah_attr.static_rate` uninitialized when it creates a DCT, and `ibv_create_ah` fails with `EINVAL`; the
  shim zeroes that field. It hooks `dlsym` because NVSHMEM resolves `ibv_create_ah` through
  `dlopen("libibverbs.so.1")`. The image needs `gcc`.
- `hack/e2e/iro.yaml` is applied, which starts IRO with `--vllm-ranks-per-pod=4` and
  `--vllm-api-port=8000`.

## Usage

```sh
bash hack/e2e-member-unreadable/run.sh     # stops dp3's API
bash hack/e2e-member-unreadable/run.sh 1   # stops dp1's API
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
| `DETECT_TIMEOUT` | `30` | seconds to wait for the journal to report the unreadable member |
| `RESET_TIMEOUT` | `150` | seconds to wait for the group reset after the fault |
| `DIAGNOSIS_TIMEOUT` | `75` | the value of `--ft-diagnosis-timeout`, used to judge the reset time |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, stop the server, follow the journal to the reset, check the criteria, print the timings |
| `inject-member-unreadable.sh` | `pause` SIGSTOPs one rank's `vllm serve` process and prints `paused_at`; `resume` exists only to clean up a failed run; `probe` prints the process tree |

## Checks

| Check | Where it comes from |
|---|---|
| IRO reports a fault naming the member as unreachable | journal |
| every readable rank still reports healthy | the ranks' own HTTP API |
| no member is excluded while the rank is unreadable | journal |
| no reconfig is sent | IRO log, `reconfig started` |
| exactly one group reset, reason `diagnosis_deadline` | IRO log, `group reset requested` |
| the reset lands within the diagnosis deadline, not earlier | journal `since` against the fault |

The reset deletes the leader Pod, so there is no completion check at the end: the group is being recreated.

## Observed on the test cluster, 2026-11-17

One run stopping dp3's server:

| Started | Detected | Reset | Result |
|---|---|---|---|
| 12:56:33 | 0.29s | 75.23s after the fault | no reconfig, one reset for `diagnosis_deadline`, no member excluded |

The journal goes `serving` to `recovering` with "waiting for dp3@6830a2e7a72c2f57 (unreachable: Get
`.../v1/fault_tolerance/status`: context deadline exceeded)" while dp0, dp1 and dp2 keep reporting `healthy`.
At 12:57:49.29 it goes `starting` with `diagnosis_deadline: waiting for dp3@... (unreachable: ...)`, 75.23s
after the fault. IRO logged no `reconfig started` and one `group reset requested` with reason
`diagnosis_deadline`.

The 0.29s is the journal `since` of the step that first saw the rank unreachable; the request itself used
the 5s `--vllm-timeout`, which is why the reason says "context deadline exceeded".
