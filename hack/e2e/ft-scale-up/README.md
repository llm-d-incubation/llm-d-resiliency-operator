# FT scale-up experiment

This launcher runs DeepSeek-V2-Lite with the external-load-balancing scale-up API from
[vLLM 86e28a7](https://github.com/vllm-project/vllm/pull/68379). The GPU validation covers a nonleader worker
with one DP rank per Pod. The initial
group is bootstrapped by the test. Replacement workers start in standby and IRO launches them.

## Setup

Use an LWS with two Pods, one GPU per Pod, restart policy `None` and working cross-node GPU RDMA for
`nixl_ep`. Set `DP_SIZE=2`, expose the Pod UID as `POD_UID`, and start `python3 /config/launcher.py`.
LWS supplies `LWS_WORKER_INDEX`. Mount the launcher at `/config/launcher.py`, an empty writable directory
at `/work`, and the same nonempty API key at `/auth/token` in the operator and model Pods. Restrict the
launcher and vLLM ports to trusted peers. The fixture uses HTTP and is intended for an isolated test namespace.

Start the first two ranks once, from loopback inside each Pod. Supply the IP of the leader Pod in
`MASTER_IP` for both. The launcher retains the accepted request for the lifetime of the process.

```sh
python3 - <<'PY'
import json
import os
from pathlib import Path
from urllib.request import Request, urlopen

rank = os.environ["LWS_WORKER_INDEX"]
body = dict(initial=True, request_id="initial", pod_uid=os.environ["POD_UID"],
            master_ip=os.environ["MASTER_IP"], rpc_port=13345)
headers = {"Authorization": "Bearer " + Path("/auth/token").read_text().strip(),
           "Content-Type": "application/json"}
req = Request(f"http://127.0.0.1:9256/ranks/{rank}", json.dumps(body).encode(), headers)
with urlopen(req, timeout=5) as response:
    assert response.status == 202
PY
```

Run IRO with `--enable-engine-ft --leader-elect --engine=vllm --workload=lws`, the LWS namespace and name,
`--vllm-api-key-file=/auth/token --vllm-ft-scale-up-size=2 --vllm-dp-rpc-port=13345` and
`--ft-capacity-restore=reset-pod`. Set `--ft-growth-timeout=8m` to allow for model loading and EEP commit. The
separate repair
deadline applies to the shrink. A whole-group recreation requires bootstrapping the new initial group again.

## Several ranks in one Pod

Set `RANKS_PER_POD` to the number of GPUs in each Pod and pass the same value to IRO as `--vllm-ranks-per-pod`.
Rank `i` of the Pod runs on GPU `i` and port `8000 + i`, and the launcher serves every rank of its Pod at
`/ranks/<rank>`. Bootstrap each rank with its own request, as above. `DP_SIZE` and `--vllm-ft-scale-up-size` are
the total number of ranks.

When one rank fails, IRO shrinks the group, then calls `POST /ranks/<rank>/restart` with the rank's generation.
The launcher kills the rank's process group and waits in standby under the next generation, and IRO launches it
again through scale-up. The restarted rank joins as `dp<rank>.<generation>`. The Pod and its other ranks keep
running. To check it, kill one rank's GPU worker and confirm that `.last_incident.restarted` names that rank,
that `.last_incident.outcome` is `Recovered` and that the other ranks kept their process start times.

The launcher sets `UCX_CUDA_IPC_CACHE=n` when ranks share a Pod. With the cache on, the surviving ranks keep the dead
rank's GPU memory mapped after scale-down, and the restarted rank fails its free memory check.

## Check the recovery

1. Confirm baseline inference on both ranks. Record worker and leader Pod UIDs and survivor process start times.
2. In the **test worker** Pod, terminate its GPU worker subprocess. Keep the launcher and API server alive.
3. Watch the journal ConfigMap. After the shrink, `incident.serving_restored` must be set, and
   `incident.target_members` must be 2. Run an inference request on the survivor.
4. LWS creates a replacement worker with a fresh UID. To exercise failover, restart IRO while the journal
   contains a growth request. Record its request ID before and after the restart.
5. Check the completed journal with the command below. Verify inference on each Pod, the new worker UID,
   and the original survivor UID and process start times. For an unsuccessful commit the expected terminal
   outcome is `Reset`, with no capacity-restored timestamp.

```sh
kubectl --context "$CTX" -n "$NAMESPACE" get cm "$LWS_NAME-ft-state" -o json |
  jq -e '.data["state.json"] | fromjson |
    .incident == null and .last_incident.outcome == "Recovered" and
    .last_incident.target_members == 2 and
    .last_incident.serving_restored != null and .last_incident.capacity_restored != null and
    ([.members[] | select(. == "admitted")] | length == 2) and
    ([.last_incident.reconfigs[] | select(.progress.State == "Succeeded")] | length == 2)'
```
