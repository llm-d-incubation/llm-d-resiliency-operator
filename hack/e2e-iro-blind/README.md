# IRO cannot see the group, on a real cluster

Runs both endings of `docs/failures/iro-blind.md` against a live LeaderWorkerSet: a NetworkPolicy cuts IRO off
from the engines. Removed before `--ft-unseen-timeout`, the run must leave everything as it was; left in
place, IRO must reset the group with reason `unseen`.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`, with IRO started with a shortened `--ft-unseen-timeout=90s`.

## What the injection relies on

The policy denies all ingress to the vLLM Pod (`app: dsv2lite`), so IRO's status and health reads time out and
`Observe` returns no admitted member that it can read. `Discover` keeps working, because that path goes to the
API server, not the Pod. That is the state the controller records in `unseen_since` and treats as paused
deadlines (`step.go:181-205`, `resume`).

- Remove the policy before the timeout: `resume` shifts the deadlines forward and clears `unseen_since`, and
  the group is unchanged.
- Leave it past `--ft-unseen-timeout`: `resetAll` with reason `unseen`, and the group is recreated.

The kubelet exec path is not affected by the policy, so the harness still reads completions from inside the
Pod. The harness runs with `--ft-unseen-timeout=90s` so the second phase does not take the default ten
minutes; remove that flag from `hack/e2e/iro.yaml` afterwards.

## Prerequisites

- `hack/e2e/lws.yaml` is applied: one Pod, four ranks, DeepSeek-V2-Lite, TP=1/DP=4/EP=4 with 96
  redundant experts, `--all2all-backend nixl_ep`, `--cpu-distributed-timeout-seconds 30`,
  `restartPolicy: None`.
- `hack/e2e/iro.yaml` is applied with `--ft-unseen-timeout=90s` and the default
  `--ft-capacity-restore=reset-pod`, and the IRO Deployment has rolled out.
- The journal reports `phase=serving` with four admitted members.
- The container start builds a shim and preloads it. NVSHMEM 3.4.5, which the image carries, leaves
  `ibv_ah_attr.static_rate` uninitialized when it creates a DCT, and `ibv_create_ah` fails with `EINVAL`; the
  shim zeroes that field. It hooks `dlsym` because NVSHMEM resolves `ibv_create_ah` through
  `dlopen("libibverbs.so.1")`. The image needs `gcc`.

## Usage

```sh
bash hack/e2e-iro-blind/run.sh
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
| `UNSEEN_TIMEOUT` | `90` | the value of `--ft-unseen-timeout`, in seconds |
| `RECOVERY_TIMEOUT` | `900` | seconds to wait for the new group to serve |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, the short cut and the long cut, follow the journal, check the criteria; it creates and removes its own NetworkPolicy |

## Checks

| Check | Where it comes from |
|---|---|
| IRO records the blind state in `unseen_since` | journal |
| after the short cut, IRO resumes with the group still serving and no reset | journal, IRO log |
| after the long cut, exactly one reset, reason `unseen` | IRO log, `group reset requested` |
| the journal leaves for `starting` with an `unseen` reason | journal |
| the new group serves with four admitted members | journal |
| the Pod was replaced and every admitted member is new | Pod object, journal |
| every rank answers a completion | the ranks' own HTTP API |

## Observed on the test cluster, 2026-11-18

One run with `--ft-unseen-timeout=90s`:

| Phase | Cut | Outcome | Result |
|---|---|---|---|
| short cut | 39s until IRO recorded the blind state | policy removed, IRO resumed, group still serving, no reset | PASS |
| long cut | 91s from the last readable member | reset `unseen` at 09:27:22, new group serving at 09:31:32 | PASS |

The NetworkPolicy takes tens of seconds to take effect: 77s in a first attempt and 39s in the recorded one. On
the long cut IRO first saw three ranks unreachable while one still answered, which it reported as `recovering`
with "waiting for dp0@..., dp1@..., dp3@... (unreachable: context deadline exceeded)". The unseen clock
started once no admitted member could be read, at 09:25:51, and the reset followed at 09:27:22 with "unseen:
no admitted member could be read since 2026-11-18T09:25:51Z". The new group served at 09:31:32 with a new Pod
UID and four new members.

A first attempt passed every check except the last completion, whose `kubectl exec` returned no code after a
client-side API timeout; the same four completions answered 200 immediately afterwards. The harness now
retries a completion once when the exec returns nothing.
