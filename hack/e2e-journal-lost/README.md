# The journal is lost, on a real cluster

Runs the "the journal is lost" scenario from `docs/failures/journal-lost.md` against a live LeaderWorkerSet:
the journal ConfigMap is deleted while the group serves, IRO restarts on top of it, and the run checks that
the new leader records the Pods and admits every serving member without resetting anything.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`.

## What the injection relies on

The journal is read when a controller is constructed and again after any save conflict: `runner.go:48` drops
the controller on `journal.ErrConflict` and the next tick reloads it. A running leader that has nothing to
save does not notice a deleted journal at all, because a save is skipped when the record is unchanged
(`bytes.Equal` in `save`). Deleting the ConfigMap and restarting IRO forces the moment the journal is read,
which is the state the page describes.

The ConfigMap store answers an empty record and an empty version when the object is missing
(`journal.go:42-46`), so the new leader starts from a fresh record with phase `starting` and reason
`new group`, observes the same Pods (same identity) and admits every member that reports serving. Same member
IDs, same Pod UID, no reset.

Nothing touches the engine: IRO restarts, the group keeps serving, and the only cluster object removed besides
the journal is the IRO Pod itself.

## Prerequisites

- `hack/e2e/lws.yaml` is applied: one Pod, four ranks, DeepSeek-V2-Lite, TP=1/DP=4/EP=4 with 96
  redundant experts, `--all2all-backend nixl_ep`, `--cpu-distributed-timeout-seconds 30`,
  `restartPolicy: None`.
- `hack/e2e/iro.yaml` is applied with the default `--ft-capacity-restore=reset-pod`.
- The journal reports `phase=serving` with four admitted members and every rank serves a completion.
- The container start builds a shim and preloads it. NVSHMEM 3.4.5, which the image carries, leaves
  `ibv_ah_attr.static_rate` uninitialized when it creates a DCT, and `ibv_create_ah` fails with `EINVAL`; the
  shim zeroes that field. It hooks `dlsym` because NVSHMEM resolves `ibv_create_ah` through
  `dlopen("libibverbs.so.1")`. The image needs `gcc`.

## Usage

```sh
bash hack/e2e-journal-lost/run.sh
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
| `RECOVERY_TIMEOUT` | `300` | seconds to wait for a serving journal after the restart |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, delete the journal, restart IRO, follow the recreated journal, check the criteria, print the timing |

## Checks

| Check | Where it comes from |
|---|---|
| a new leader recorded the Pods and admitted the serving members | journal |
| the journal was recreated with a new UID | ConfigMap object |
| the same members are admitted | journal, before and after |
| the group's Pod was never reset | Pod object |
| no group reset, no reconfig, no per-Pod reset | IRO log |
| every rank still serves a completion | the ranks' own HTTP API |
| time to a serving journal | journal `since` against `deleted_at` |

## Observed on the test cluster, 2026-11-18

One run deleting the journal and the IRO Pod while the group served:

| Deleted | Serving journal | Result |
|---|---|---|
| 08:47:36 | 17.9s | journal recreated, same members admitted, no reset, every check passed |

The journal was absent at 08:47:43 and back to `serving` with the same four admitted members at 08:47:53.89.
The ConfigMap's UID changed (`115388ce` -> `529e1483`) while the group's Pod kept its UID; IRO logged no
`group reset requested`, no `reconfig started` and no `pod reset requested`, and every rank still answered a
completion.

The 17.9s is the replacement IRO Pod's startup plus the leader lease, about 15s of it.
