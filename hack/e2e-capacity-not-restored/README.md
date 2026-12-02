# The failed Pod cannot come back: the reset-all variant, on a real cluster

Runs the `--ft-capacity-restore=reset-all` half of `docs/failures/capacity-not-restored.md` against a live
LeaderWorkerSet: one admitted member dies, IRO removes it, and the run checks that a full group reset follows
instead of the group staying below full.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`, with IRO started with `--ft-capacity-restore=reset-all`.

## Which half this covers

The page has two pass criteria, and this deployment can only reach one of them:

- Default `reset-pod`: the capacity step targets a Pod whose members are all excluded
  (`internal/controller/enginefault/capacity.go:99`). With one Pod that is an empty group, which the policy
  answers `Unrecoverable`, so the capacity step is never entered. With an engine that cannot grow, the default
  mode also returns before any `Reset` call (`capacity.go:44`): it marks the failed Pod's members `Rejected`
  and leaves the group below full.
- `reset-all`: the first `Excluded` or `Rejected` member triggers a full reset with reason `capacity`
  (`capacity.go:19`). That is what this harness runs.

## Prerequisites

- `hack/e2e/lws.yaml` is applied: one Pod, four ranks, DeepSeek-V2-Lite, TP=1/DP=4/EP=4 with 96
  redundant experts, `--all2all-backend nixl_ep`, `--cpu-distributed-timeout-seconds 30`,
  `restartPolicy: None`.
- `hack/e2e/iro.yaml` is applied with `--ft-capacity-restore=reset-all`, and the IRO deployment has
  rolled out, so the running leader carries the flag.
- The journal reports `phase=serving` with four admitted members and every rank reports `healthy`.
- The container start builds a shim and preloads it. NVSHMEM 3.4.5, which the image carries, leaves
  `ibv_ah_attr.static_rate` uninitialized when it creates a DCT, and `ibv_create_ah` fails with `EINVAL`; the
  shim zeroes that field. It hooks `dlsym` because NVSHMEM resolves `ibv_create_ah` through
  `dlopen("libibverbs.so.1")`. The image needs `gcc`.

## Usage

```sh
bash hack/e2e-capacity-not-restored/run.sh     # kills dp2
bash hack/e2e-capacity-not-restored/run.sh 1   # kills dp1
```

After the run, remove `--ft-capacity-restore=reset-all` from the IRO manifest and re-apply it; the other
harnesses expect the default mode, where a member death leaves the group serving below full.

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
| `RESET_TIMEOUT` | `240` | seconds to wait for the capacity reset after the kill |
| `RECOVERY_TIMEOUT` | `900` | seconds to wait for the new group to serve |
| `LOAD_TOKENS` | `16384` | tokens per load request; `0` skips the load |
| `KILL_DELAY` | `6` | seconds between starting the load and the kill |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight, load, kill one admitted rank, follow the journal to the capacity reset, then to the new group, check the criteria, print the timings |
| `load.sh` | one long completion per rank, so no engine is between steps when the fault arrives |
| `inject-capacity-not-restored.sh` | SIGKILLs one rank's EngineCore and leaves its API server up; prints `killed_at` |

## Checks

| Check | Where it comes from |
|---|---|
| exactly one reconfig starts, and it removes the killed rank | IRO log, `reconfig started` |
| exactly one group reset, reason `capacity` | IRO log, `group reset requested` |
| no per-Pod reset is requested | IRO log, `pod reset requested` |
| the journal leaves serving for `starting` with a capacity reason | journal |
| the new group serves with four admitted members | journal |
| the Pod was replaced and every admitted member is new | Pod object, journal |
| every rank answers a completion | the ranks' own HTTP API |
| time to the capacity reset and time to serve again | journal `since` against `killed_at` |

## Observed on the test cluster, 2026-11-17

One run with `--ft-capacity-restore=reset-all` and `LOAD_TOKENS=16384`, killing dp2:

| Started | Reset | Serving again | Result |
|---|---|---|---|
| 16:33:49 | 32.30s | 284s | one reconfig removing dp2, one group reset for `capacity`, every check passed |

The journal goes `serving` to `recovering` 0.3s after the kill, naming dp2 as `engine process exited` and
waiting for the survivors to detect it; the removal reconfig lands at 16:34:19, and the journal goes
`starting` with `capacity: restoring capacity` at 16:34:21.55, 32.30s after the kill. The new group serves
with four admitted members at 16:38:33.55.

IRO logged one `reconfig started` removing dp2, one `group reset requested` with `reason="capacity"`, and no
`pod reset requested` at all. The Pod's UID changed and every admitted member is new.

The 32.30s is the `--cpu-distributed-timeout-seconds 30` collective timeout plus the reset step; the 284s is
the replacement Pod's model load.
