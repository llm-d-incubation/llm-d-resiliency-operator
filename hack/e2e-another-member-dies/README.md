# Another member dies after a shrink, on a real cluster

Runs the "another member dies after a shrink" scenario from `docs/failures/another-member-dies.md`
against a live LeaderWorkerSet: the group already serves below full after one member died, a second
admitted member's engine is killed while every surviving rank is generating, and the run checks that IRO
removes it in a single reconfig that names only members still admitted and leaves the earlier excluded
member out.

The deployment is the same for every fault scenario: `hack/e2e/lws.yaml` and `hack/e2e/iro.yaml`, applied as
described in `hack/e2e/README.md`.

## Prerequisites

- `hack/e2e/lws.yaml` is applied: one Pod, four ranks, DeepSeek-V2-Lite, TP=1/DP=4/EP=4 with 96
  redundant experts, `--all2all-backend nixl_ep`, `--cpu-distributed-timeout-seconds 30`,
  `restartPolicy: None`.
- The group serves with three admitted members and one excluded. Run
  `bash hack/e2e-member-dies/run.sh` first, which kills dp2 and leaves dp0, dp1 and dp3 serving; this
  harness refuses to start from a full group.
- The expert slots still cover every logical expert after the second death:
  `(4-2)*(64+96)/4 = 80 >= 64`. From the three-member state a third death must not happen in the same
  run, or one rank is left holding `(64+96)/4 = 40` slots and the scale-down cannot succeed.
- The container start builds a shim and preloads it. NVSHMEM 3.4.5, which the image carries, leaves
  `ibv_ah_attr.static_rate` uninitialized when it creates a DCT, and `ibv_create_ah` fails with `EINVAL`; the
  shim zeroes that field. It hooks `dlsym` because NVSHMEM resolves `ibv_create_ah` through
  `dlopen("libibverbs.so.1")`. The image needs `gcc`.
- `hack/e2e/iro.yaml` is applied, which starts IRO with `--vllm-ranks-per-pod=4` and
  `--vllm-api-port=8000`.

## Usage

```sh
bash hack/e2e-another-member-dies/run.sh     # kills dp1
bash hack/e2e-another-member-dies/run.sh 3   # kills dp3
```

The rank has to be admitted when the run starts; the script stops with the admitted set if it is not. The
default, dp1, leaves dp0, the DP coordinator that hosts the store, and dp3 serving, so the second reconfig
covers removal alone. dp2 is excluded here, so killing it again is not this scenario.

| Variable | Default | Meaning |
|---|---|---|
| `NAMESPACE` | required | namespace of the LWS and the journal |
| `POD` | `dsv2lite-0` | Pod holding the ranks |
| `CONTAINER` | `vllm` | container holding the ranks |
| `RANKS` | `4` | members in the group |
| `EXPECT_ADMITTED` | `RANKS - 1` | admitted members the group serves with before the kill |
| `APIPORT` | `8000` | first rank's port; rank `i` listens on this port plus `i` |
| `STATE_CM` | `dsv2lite-ft-state` | journal ConfigMap |
| `MODEL` | `deepseek-ai/DeepSeek-V2-Lite` | model name for completions |
| `IRO_DEPLOY` | `iro` | deployment whose log holds the reconfigs |
| `IRO_NAMESPACE` | `NAMESPACE` | namespace of that deployment |
| `RECOVERY_TIMEOUT` | `300` | seconds to wait for the group to serve with two members |
| `LOAD_TOKENS` | `16384` | tokens per load request; `0` skips the load |
| `KILL_DELAY` | `6` | seconds between starting the load and the kill |
| `KUBE_CONTEXT` | required | kubectl context for every call; the scripts never use the ambient context |
| `KUBE_SERVER` | unset | API server URL to use instead of the context's. Set it when the context's hostname resolves to an endpoint that answers reads but hangs `exec` and `logs` |
| `KUBE_TLS_SERVER_NAME` | unset | TLS name for `KUBE_SERVER`; required when that is set |

## Files

| File | What it does |
|---|---|
| `run.sh` | preflight against the shrunk group, load, kill one admitted rank, follow the journal, check the criteria, print the timings |
| `load.sh` | one long completion per admitted rank, so no engine is between steps when the fault arrives |
| `inject-another-member-dies.sh` | SIGKILLs one admitted rank's EngineCore and leaves its API server up; prints `killed_at` |

## Checks

| Check | Where it comes from |
|---|---|
| the group starts with three admitted members and an excluded one | journal |
| the group reaches `serving` with two admitted members | journal |
| exactly one reconfig starts, names the dead rank, adds nothing | IRO log, `reconfig started` |
| the reconfig does not name the member an earlier death already excluded | IRO log, `remove` |
| the earlier excluded member stays excluded | journal |
| no group reset is requested | IRO log, `group reset requested` |
| the Pod keeps its UID and restart count | Pod object |
| the dead member ends `rejected`, or `excluded` while its Pod holds admitted members | journal |
| every surviving rank answers a completion | the ranks' own HTTP API |
| time to detect and time to recover | journal `since` against `killed_at` |

The group stays below full here for the same reason as in the first-death run: all four ranks share one Pod,
IRO resets a Pod only when every member in it is excluded, and two members are still admitted.

## Observed on the test cluster, 2026-11-17

Two consecutive runs on one group with `LOAD_TOKENS=16384`, the first producing the shrunk state:

| Run | Killed | Started | Detected | Recovered | Result |
|---|---|---|---|---|---|
| first death, `hack/e2e-member-dies` | dp2 | 12:19:41 | 0.17s | 31.17s | serving with 3 members, one reconfig, every check passed |
| this harness | dp1 | 12:22:35 | 0.45s | 18.45s | serving with 2 members, one reconfig naming dp1 only, dp2 still excluded, every check passed |

For the second run the journal goes `serving` to `recovering` at 12:22:36.06, naming dp1 as `engine process
exited`, then `serving` with `admitted:2,excluded:2` at 12:22:54.06. IRO logs one `reconfig started` at
12:22:41.09 with `remove=["dp1@300f8b724247dc3a"]` and `add=null`, finishing `Succeeded` at 12:22:54.07 with
"2 ranks healthy". dp2, excluded by the earlier death, is not named and stays excluded; the Pod keeps its UID
and restart count.

In the first-death run the journal entered `recovering` 0.17s after the kill, but the reconfig did not start
until 30.2s later, while IRO waited for the surviving ranks to leave the CPU gloo all-reduce, which
`--cpu-distributed-timeout-seconds 30` bounds. After that recovery the survivors detected the second death
5.5s after the kill and the reconfig itself ran for 13.0s.

The second run leaves the group with two admitted members, dp0 and dp3, and two excluded, dp1 and dp2.
