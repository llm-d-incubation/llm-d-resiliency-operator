# The IRO leader dies, on a real cluster: the idle failover

Runs the idle-failover variant of `docs/failures/leader-dies.md` against a live LeaderWorkerSet: the IRO Pod
is deleted while the group serves and nothing is in flight, and the run checks that the replacement leader
continues from the journal with the record unchanged and no action taken.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`.

## Which variant this covers

The page is about a leader dying mid-reconfig. On this deployment a single-death reconfig lasts 1–13s, while
the replacement leader takes about 29s to acquire the lease, so a new leader almost always finds the reconfig
already finished. The three in-flight crash points the test plan lists belong to the kind tier, where the fake
journal and engine can be paused at will; this harness covers the idle case, which the page's note in the test
plan calls out as having no page of its own yet.

What makes the idle case worth a cluster run: the journal is the only state the new leader has. The harness
compares the record before and after the failover twice — as rendered, and by the SHA-256 of `state.json` — so
"continues from the journal" means the same bytes, not merely the same phase.

## Prerequisites

- `hack/e2e/lws.yaml` is applied: one Pod, four ranks, DeepSeek-V2-Lite, TP=1/DP=4/EP=4 with 96
  redundant experts, `--all2all-backend nixl_ep`, `--cpu-distributed-timeout-seconds 30`,
  `restartPolicy: None`.
- `hack/e2e/iro.yaml` is applied with the default args.
- The journal reports `phase=serving` with four admitted members and every rank serves a completion.
- The container start builds a shim and preloads it. NVSHMEM 3.4.5, which the image carries, leaves
  `ibv_ah_attr.static_rate` uninitialized when it creates a DCT, and `ibv_create_ah` fails with `EINVAL`; the
  shim zeroes that field. It hooks `dlsym` because NVSHMEM resolves `ibv_create_ah` through
  `dlopen("libibverbs.so.1")`. The image needs `gcc`.

## Usage

```sh
bash hack/e2e-leader-dies/run.sh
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
| `IRO_DEPLOY` | `iro` | deployment whose Pod is deleted and whose log holds the lease |
| `IRO_NAMESPACE` | `NAMESPACE` | namespace of that deployment |
| `LEASE_TIMEOUT` | `180` | seconds to wait for a replacement leader |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, delete the IRO Pod, wait for the lease, compare the journal, check the criteria, print the timing |

## Checks

| Check | Where it comes from |
|---|---|
| a replacement IRO Pod acquires the leader lease | the new Pod's log, `Successfully acquired lease` |
| the journal record is unchanged, as rendered and by SHA-256 | journal |
| the same members are still admitted | journal |
| the group's Pod keeps its UID and restart count | Pod object |
| the new leader sends no reconfig and requests no reset | IRO log |
| every rank still serves a completion | the ranks' own HTTP API |
| time to a new leader | against the Pod's deletion |

## Observed on the test cluster, 2026-11-18

One run deleting the leader while nothing was in flight:

| Deleted | New leader | Result |
|---|---|---|
| the running `iro-7cc4b64b45-skd9f` | 29.0s | record unchanged, same members, no action, every check passed |

`iro-7cc4b64b45-4snr8` acquired the lease 29.0s after the deletion. The journal's `state.json` hashed
identically before and after, the same four member IDs stayed admitted, the vLLM Pod kept its UID and zero
restarts, and the new leader logged no `reconfig started` and no `group reset requested`. Every rank answered
a completion.

The 29.0s is the replacement Pod's startup plus the leader lease.
