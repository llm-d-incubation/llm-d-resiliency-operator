# A Pod is lost, on a real cluster

Runs the "a Pod is lost" scenario from `docs/failures/pod-lost.md` against a live LeaderWorkerSet: the Pod
is deleted while the group serves, and the run checks that IRO does not act on the lost members and starts a
new group once the workload has replaced the Pod.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`.

## Which ending this deployment produces

The LWS holds the whole group in one Pod (`size: 1`), so a deleted Pod is a recreated group, not a member
replacement. IRO follows that: while the workload reports the group recreating it waits, and when the
replacement Pod appears with a new identity it starts over with reason `new group` and admits the new
members. This run checks the page's "a new group" ending.

The other ending needs a group with more than one Pod: the workload replaces one worker Pod, IRO adds that
Pod's members as terminal with detail `pod lost`, and a reconfig removes them. "Full again" also needs an
engine that can grow, since admitting the replacement's members is growth; this one cannot, so a multi-Pod run
here would end "serving with fewer members". Neither is reachable in the single-Pod shape, so the removal path
stays with the kind tier.

## Prerequisites

- `hack/e2e/lws.yaml` is applied: one Pod, four ranks, DeepSeek-V2-Lite, TP=1/DP=4/EP=4 with 96
  redundant experts, `--all2all-backend nixl_ep`, `--cpu-distributed-timeout-seconds 30`,
  `restartPolicy: None`.
- The journal reports `phase=serving` with four admitted members.
- The container start builds a shim and preloads it. NVSHMEM 3.4.5, which the image carries, leaves
  `ibv_ah_attr.static_rate` uninitialized when it creates a DCT, and `ibv_create_ah` fails with `EINVAL`; the
  shim zeroes that field. It hooks `dlsym` because NVSHMEM resolves `ibv_create_ah` through
  `dlopen("libibverbs.so.1")`. The image needs `gcc`.
- `hack/e2e/iro.yaml` is applied, which starts IRO with `--vllm-ranks-per-pod=4` and
  `--vllm-api-port=8000`.

## Usage

```sh
bash hack/e2e-pod-lost/run.sh
```

No rank argument: the injection is `kubectl delete pod`, and there is one Pod.

| Variable | Default | Meaning |
|---|---|---|
| `NAMESPACE` | required | namespace of the LWS and the journal |
| `POD` | `dsv2lite-0` | the Pod that is deleted |
| `CONTAINER` | `vllm` | container holding the ranks |
| `RANKS` | `4` | members in the group |
| `APIPORT` | `8000` | first rank's port; rank `i` listens on this port plus `i` |
| `STATE_CM` | `dsv2lite-ft-state` | journal ConfigMap |
| `MODEL` | `deepseek-ai/DeepSeek-V2-Lite` | model name for completions |
| `IRO_DEPLOY` | `iro` | deployment whose log holds the reconfigs |
| `IRO_NAMESPACE` | `NAMESPACE` | namespace of that deployment |
| `DETECT_TIMEOUT` | `300` | seconds to wait for IRO to start a new group |
| `RECOVERY_TIMEOUT` | `900` | seconds to wait for the new group to serve |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, delete the Pod, follow the journal to the new group, check the criteria, print the timings |

There is no inject or load script: the fault is the Pod deletion, and no request has to be in flight for IRO
to see it.

## Checks

| Check | Where it comes from |
|---|---|
| IRO starts over instead of acting on the lost members | journal |
| the restart reason is `new group` | journal |
| no reconfig is sent | IRO log, `reconfig started` |
| no group reset is requested | IRO log, `group reset requested` |
| the Pod was replaced with a new UID | Pod object |
| every admitted member is new | journal, before and after |
| the new group serves with four admitted members | journal |
| every rank answers a completion | the ranks' own HTTP API |
| time to the new group and time to serve again | journal `since` against `deleted_at` |

## Observed on the test cluster, 2026-11-17

One run deleting `dsv2lite-0`:

| Deleted | New group | Serving again | Result |
|---|---|---|---|
| 13:19:12 | 34.06s | 266s | new group, no reconfig, no reset, every check passed |

The journal kept `serving` with the old members while the LWS recreated the Pod, went `starting` with reason
`new group` at 13:19:46.06, and reached `serving` with four admitted members at 13:23:38.06. IRO logged no
`reconfig started` and no `group reset requested`; the Pod's UID changed and every admitted member ID is new.

The 34.06s is the Pod replacement plus the next poll; the 266s is the model load before the ranks answer.
