# A reconfig fails, on a real cluster

Runs the "a reconfig fails" scenario from `docs/failures/reconfig-fails.md` against a live LeaderWorkerSet:
more ranks die than the expert redundancy covers, the scale-down the policy proposes cannot place every
logical expert, and the run checks that the engine reports a group-scoped failure and IRO resets the whole
group instead of keeping a partial membership.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`.

## What the injection relies on

The group has 64 routed experts and 96 redundant copies over four ranks, so each rank holds
`(64+96)/4 = 40` slots. Killing three ranks leaves one survivor with 40 slots against 64 logical experts, so
the removal the policy proposes cannot complete. The policy does not check expert redundancy: it proposes the
removal, the engine accepts the instruction, and the apply fails, which is the plan's distinction for this
page.

Killing the three non-coordinator ranks leaves dp0, which also hosts the FT store, so the failed reconfig
does not need the store to move. `run.sh "0 1 2"` leaves dp3 and also moves the store into the same failed
attempt, a different variant.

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
bash hack/e2e-reconfig-fails/run.sh          # kills dp1, dp2, dp3
bash hack/e2e-reconfig-fails/run.sh "0 1 2"  # kills dp0, dp1, dp2 and moves the store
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
| `RESET_TIMEOUT` | `300` | seconds to wait for the failed reconfig and the reset |
| `RECOVERY_TIMEOUT` | `900` | seconds to wait for the new group to serve |
| `LOAD_TOKENS` | `16384` | tokens per load request; `0` skips the load |
| `KILL_DELAY` | `6` | seconds between starting the load and the kill |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, load, kill the ranks, follow the journal to the reset, then to the new group, check the criteria, print the timings |
| `load.sh` | one long completion per rank, so no engine is between steps when the fault arrives |
| `inject-reconfig-fails.sh` | SIGKILLs the listed ranks' EngineCores in one exec and leaves their API servers up; prints `killed_at` once |

## Checks

| Check | Where it comes from |
|---|---|
| exactly one reconfig starts, removes the killed ranks, adds nothing | IRO log, `reconfig started` |
| the progress is `Failed` with scope `Group` | IRO log, `reconfig finished` |
| exactly one group reset, reason `reconfig_failed` | IRO log, `group reset requested` |
| no per-Pod reset is requested | IRO log, `pod reset requested` |
| the journal leaves serving for `starting` with a `reconfig_failed` reason | journal |
| the new group serves with four admitted members | journal |
| no member of the failed attempt is still admitted | journal, before and after |
| the Pod was replaced | Pod object |
| every rank answers a completion | the ranks' own HTTP API |
| time to the reset and time to serve again | journal `since` against `killed_at` |

## Observed on the test cluster, 2026-11-17

One run with `LOAD_TOKENS=16384`, killing dp1, dp2 and dp3:

| Started | Reset | Serving again | Result |
|---|---|---|---|
| 17:33:10 | 6.04s | 514s | one reconfig removing the three, group-scoped `Failed`, one reset for `reconfig_failed`, every check passed |

The journal goes from `serving` to `starting` with "reconfig_failed: dp0@2fb78a9ca08485a2 died during the
reconfig: dead, failed request iro-ft-407448ef7f6a2fab55572ccc747078e9 One or more workers failed". IRO logged
one reconfig removing ranks 1, 2 and 3, one `reconfig finished` with `state="Failed" scope="Group"`, and one
`group reset requested` with `reason="reconfig_failed"`, and no `pod reset requested`. The Pod came back with
a new UID and four new members.

The failure arrived 6.04s after the kill rather than at the 30s collective timeout: with three of four engines
gone, the coordinator's request failed immediately and its engine exited, so IRO saw the last participant die
during the reconfig. The survivors could not have placed 64 experts on the single rank's 40 slots, but this
run shows the failure as a participant dying during the reconfig rather than a live survivor refusing an
undersized move. Both are group-scoped failures of the same reconfig, and the reset path is the same.
