# A member hangs, on a real cluster

Runs the "a member hangs" scenario from `docs/failures/member-hangs.md` against a live LeaderWorkerSet: one
rank's engine stops making progress without exiting, its peers report a collective fault, and the run checks
that IRO removes nothing, waits out `--ft-diagnosis-timeout`, and then resets the whole group.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`.

## What the injection relies on

The engine is stalled with `SIGSTOP` on its EngineCore and never resumed, so the rank keeps its process and
its API server. Nothing about it is terminal: the peers report `unhealthy` with a collective `RuntimeError`
once `--cpu-distributed-timeout-seconds` (30 here) expires, and the hung rank keeps reporting `healthy`. With
no member terminal and a healthy rank present, the policy waits, and the only deadline left is the diagnosis
one: `--ft-diagnosis-timeout`, 75s by default, counted from the moment the group entered `recovering`.

The harness therefore checks a negative result. A reconfig here would mean IRO guessed that the hung rank was
gone; the expected trace is no reconfig at all, then one group reset with reason `diagnosis_deadline`.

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
bash hack/e2e-member-hangs/run.sh     # hangs dp3
bash hack/e2e-member-hangs/run.sh 1   # hangs dp1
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
| `PAUSE_TIMEOUT` | `120` | seconds to wait for the journal to report the fault |
| `RESET_TIMEOUT` | `150` | seconds to wait for the group reset after the fault |
| `DIAGNOSIS_TIMEOUT` | `75` | the value of `--ft-diagnosis-timeout`, used to judge the reset time |
| `LOAD_TOKENS` | `16384` | tokens per load request; `0` skips the load |
| `KILL_DELAY` | `6` | seconds between starting the load and the stall |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, load, stall without resuming, follow the journal to the reset, check the criteria, print the timings |
| `load.sh` | one long completion per rank, so no engine is between steps when the fault arrives |
| `inject-member-hangs.sh` | `pause` SIGSTOPs one rank's EngineCore and prints `paused_at`; `resume` exists only to clean up a failed run; `probe` prints the process tree |

## Checks

| Check | Where it comes from |
|---|---|
| the group reports a fault while the rank is hung | journal |
| no reconfig is sent | IRO log, `reconfig started` |
| exactly one group reset, reason `diagnosis_deadline` | IRO log, `group reset requested` |
| the reset lands within the diagnosis deadline, not earlier | journal `since` against the fault |
| no member is excluded while the group waits | journal |

The reset deletes the leader Pod, so there is no completion check at the end: the group is being recreated.

## Observed on the test cluster, 2026-11-17

One run with `LOAD_TOKENS=16384`, hanging dp3 and never resuming it:

| Started | Detected | Reset | Result |
|---|---|---|---|
| 12:47:31 | 30.69s | 76.00s after the fault | no reconfig, one reset for `diagnosis_deadline`, no member excluded |

The journal goes `serving` to `recovering` at 12:48:02.06, naming dp0, dp1 and dp2 as `unhealthy:
RuntimeError mask=[0 0 0 0]` and "waiting for dp3 to detect it". At 12:49:18.06 it goes `starting` with
`diagnosis_deadline: ... (unhealthy: ...); waiting for dp3 ...`, 76.00s after entering `recovering`. IRO
logged no `reconfig started` and one `group reset requested` with reason `diagnosis_deadline`, and the
journal showed no member excluded at any point.

The 30.69s to detect is the `--cpu-distributed-timeout-seconds 30` collective timeout. The 76.00s is the
`--ft-diagnosis-timeout 75` deadline plus the 1s poll interval.
