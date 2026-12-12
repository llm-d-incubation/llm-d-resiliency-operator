// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

//nolint:testpackage // Tests inspect the driver-private rank observations.
package vllm

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/llm-d/llm-d-resiliency-operator/internal/engine"
)

func TestScaleUpRestoresMissingSlot(t *testing.T) {
	t.Parallel()
	const survivor, replacement = engine.MemberID("dp0@old"), engine.MemberID("dp1@new")
	const requestID = "restore-dp1"

	instructed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var payload struct {
			Instruction string `json:"instruction"`
			RequestID   string `json:"request_id"`
			Params      struct {
				Size int `json:"new_data_parallel_size"`
			} `json:"params"`
		}
		if err := json.NewDecoder(req.Body).Decode(&payload); err != nil ||
			req.URL.Path != "/v1/fault_tolerance/apply" || payload.Instruction != "scale_up" ||
			payload.RequestID != requestID || payload.Params.Size != 2 {
			t.Errorf("unexpected scale-up request: %s %+v %v", req.URL.Path, payload, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		close(instructed)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	launched := make(chan map[string]any, 1)
	launcher := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodGet {
			rank := 1
			reply(w, launcherStatus{UID: "new", Rank: &rank, Size: 2, State: "standby"})
			return
		}
		select {
		case <-instructed:
		default:
			t.Error("launcher was called before the survivor accepted scale-up")
		}
		var launch map[string]any
		if err := json.NewDecoder(req.Body).Decode(&launch); err != nil || req.URL.Path != "/ranks/1" {
			t.Errorf("unexpected launch request: %s %v", req.URL.Path, err)
		}
		launched <- launch
		w.WriteHeader(http.StatusAccepted)
	}))
	defer launcher.Close()
	host, port, err := net.SplitHostPort(launcher.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	opt := Options{APIPort: 8000, RanksPerPod: 1, StorePort: 29600, Timeout: time.Second}
	opt.ScaleUpSize = 2
	opt.LauncherPort, err = strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	opt.DPRPCPort = 13345
	adapter, err := opt.New()
	if err != nil {
		t.Fatal(err)
	}
	eng, ok := adapter.(*Engine)
	if !ok {
		t.Fatal("expected vLLM adapter")
	}
	candidate := &rank{Rank: 1, PodIP: host, PodUID: "new"}
	candidate.mergeLauncher(eng.readLauncher(t.Context(), candidate))
	if !candidate.Standby || !candidate.Reached {
		t.Fatalf("replacement was not discovered: %+v", candidate)
	}
	obs := engine.Observation{
		Members: []engine.Member{
			{Name: "dp0", PodIdentity: "old", Serving: true},
			{Name: "dp1", PodIdentity: "new", Joinable: true},
		},
		Engine: ranks{
			survivor:    {Rank: 0, Address: server.Listener.Addr().String(), PodIP: host, Reached: true, Health: 200, Status: "healthy"},
			replacement: candidate,
		},
	}
	plan := eng.Plan(obs, []engine.MemberID{survivor}, []engine.MemberID{replacement})
	if plan.Kind != engine.Change || len(plan.Add) != 1 || plan.Add[0] != replacement {
		t.Fatalf("unexpected scale-up plan: %+v", plan)
	}
	reconfig := engine.Reconfig{ID: requestID, Participants: plan.Participants, Add: plan.Add}
	acks, err := eng.Apply(t.Context(), obs, reconfig)
	if err != nil || len(acks) != 2 || !acks[0].Accepted {
		t.Fatalf("scale-up was rejected: %+v %v", acks, err)
	}
	launch := <-launched
	if launch["pod_uid"] != "new" || launch["request_id"] != requestID || launch["master_ip"] != host ||
		launch["rpc_port"] != float64(opt.DPRPCPort) {
		t.Fatalf("wrong replacement launch: %+v", launch)
	}
	old := ranksOf(obs)[survivor]
	old.FTState, old.RequestID = "completed", "another-round"
	obs.Members[1].Serving = true
	candidate.Standby, candidate.LaunchID = false, requestID
	if got := eng.Progress(obs, reconfig); got.State == engine.Succeeded {
		t.Fatalf("stale completion finished scale-up: %+v", got)
	}
	old.RequestID = requestID
	if got := eng.Progress(obs, reconfig); got.State != engine.Succeeded {
		t.Fatalf("scale-up did not finish: %+v", got)
	}
}

func TestRestoreWaitsForEveryOriginalSlot(t *testing.T) {
	t.Parallel()
	test := newFleet(t, 4, 1)
	test.eng.options.ScaleUpSize = 4
	obs := test.observe(t)
	for _, i := range []int{1, 3} {
		obs.Members[i].Serving = false
		obs.Members[i].Joinable = true
		ranksOf(obs)[four[i]].Standby = true
	}
	survivors := []engine.MemberID{four[0], four[2]}
	candidates := []engine.MemberID{four[1], four[3]}
	if plan := test.eng.Plan(obs, survivors, candidates[:1]); plan.Kind != engine.Healthy {
		t.Fatalf("incomplete replacement: %+v", plan)
	}
	if plan := test.eng.Plan(obs, survivors, candidates); plan.Kind != engine.Change || !slices.Equal(plan.Add, candidates) {
		t.Fatalf("complete replacement: %+v", plan)
	}
	ranksOf(obs)[four[3]].Rank = 1
	if plan := test.eng.Plan(obs, survivors, candidates); plan.Kind != engine.Healthy {
		t.Fatalf("duplicate slot: %+v", plan)
	}
}

func TestScaleUpProgressOutcomes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		setup func(*engine.Member, *rank, *engine.Member, *rank)
		want  engine.ProgressState
	}{
		{"survivor died", func(m *engine.Member, _ *rank, _ *engine.Member, _ *rank) { m.Terminal = true }, engine.Failed},
		{"survivor unseen", func(m *engine.Member, _ *rank, _ *engine.Member, _ *rank) { m.Unknown = true }, engine.Running},
		{"group rejected", func(_ *engine.Member, r *rank, _ *engine.Member, _ *rank) { r.FTState = "failed" }, engine.Failed},
		{"other request active", func(_ *engine.Member, r *rank, _ *engine.Member, _ *rank) { r.RequestID = "other" }, engine.Failed},
		{"replacement died", func(_ *engine.Member, _ *rank, m *engine.Member, _ *rank) { m.Terminal = true }, engine.Failed},
		{"wrong launch", func(_ *engine.Member, _ *rank, _ *engine.Member, r *rank) { r.LaunchID = "other" }, engine.Failed},
		{"replacement unseen", func(_ *engine.Member, _ *rank, m *engine.Member, r *rank) {
			m.Unknown = true
			m.Joinable = false
			r.Standby = false
		}, engine.Running},
		{"replacement starting", func(_ *engine.Member, _ *rank, _ *engine.Member, r *rank) { r.LaunchID = "grow" }, engine.Running},
		{"replacement still standby", func(_ *engine.Member, _ *rank, _ *engine.Member, _ *rank) {}, engine.DispatchPending},
		{"both complete", func(_ *engine.Member, r *rank, m *engine.Member, j *rank) {
			r.FTState = "completed"
			m.Serving = true
			j.LaunchID = "grow"
		}, engine.Succeeded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			live := &rank{Rank: 0, Reached: true, RequestID: "grow", FTState: "recovering"}
			newRank := &rank{Rank: 1, Standby: true}
			obs := engine.Observation{Members: []engine.Member{
				{Name: "dp0", PodIdentity: "old", Serving: true},
				{Name: "dp1", PodIdentity: "new", Joinable: true},
			}}
			survivor, joiner := obs.Members[0].ID(), obs.Members[1].ID()
			obs.Engine = ranks{survivor: live, joiner: newRank}
			tc.setup(&obs.Members[0], live, &obs.Members[1], newRank)
			reconfig := engine.Reconfig{ID: "grow", Participants: []engine.MemberID{survivor}, Add: []engine.MemberID{joiner}}
			got := scaleUpProgress(obs, reconfig)
			if got.State != tc.want {
				t.Fatalf("progress %+v, want %s", got, tc.want)
			}
		})
	}
}

func TestLauncherRequiresMatchingIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, reply string }{
		{"different pod", `{"pod_uid":"old","rank":0,"size":2,"state":"standby"}`},
		{"missing rank", `{"pod_uid":"new","size":2,"state":"standby"}`},
		{"different rank", `{"pod_uid":"new","rank":1,"size":2,"state":"standby"}`},
		{"different topology", `{"pod_uid":"new","rank":0,"size":3,"state":"standby"}`},
		{"standby with request", `{"pod_uid":"new","rank":0,"size":2,"state":"standby","request_id":"stale"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, err := io.WriteString(w, tc.reply)
				if err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			addr, ok := server.Listener.Addr().(*net.TCPAddr)
			if !ok {
				t.Fatal("expected TCP listener")
			}
			eng := Engine{options: Options{ScaleUpSize: 2, LauncherPort: addr.Port, Timeout: time.Second}, client: server.Client()}
			r := rank{PodUID: "new", PodIP: addr.IP.String()}
			r.mergeLauncher(eng.readLauncher(t.Context(), &r))
			if r.Standby || r.Reached || r.LaunchID != "" {
				t.Fatalf("invalid standby accepted: %+v", r)
			}
		})
	}
}

func TestScaleUpInSharedPodsRestartsInPlace(t *testing.T) {
	t.Parallel()
	opts := Options{
		APIPort: 8000, StorePort: 29600, Timeout: time.Second, RanksPerPod: 2,
		ScaleUpSize: 4, LauncherPort: 9256, DPRPCPort: 13345,
	}
	if eng, err := opts.New(); err != nil || !eng.Capabilities().Restart {
		t.Fatalf("multiple ranks in one Pod cannot restart in place: %v", err)
	}
	opts.ScaleUpSize = 0
	if eng, err := opts.New(); err != nil || eng.Capabilities().Restart {
		t.Fatalf("disabled scale-up changed multi-rank setup: %v", err)
	}
	opts.ScaleUpSize, opts.RanksPerPod = 4, 1
	if eng, err := opts.New(); err != nil || eng.Capabilities().Restart {
		t.Fatalf("one rank per Pod replaces the Pod instead: %v", err)
	}
}

func TestExitedLauncherChildDoesNotProveTerminal(t *testing.T) {
	t.Parallel()
	var target rank
	target.mergeLauncher(launcherStatus{State: "dead", RequestID: "initial"})
	if target.dead() || target.Reached || target.Standby {
		t.Fatalf("unreachable engine reported terminal or joinable: %+v", target)
	}
}

func TestObserveLeavesOutRanksWithoutTheirGeneration(t *testing.T) {
	t.Parallel()
	test := newFleet(t, 1, 2)
	test.eng.options.ScaleUpSize = 2
	if obs := test.observe(t); len(obs.Members) != 0 {
		t.Fatalf("named ranks without reading their launcher: %+v", obs.Members)
	}
	test.eng.options.ScaleUpSize = 0
	if obs := test.observe(t); len(obs.Members) != 2 {
		t.Fatalf("members %+v", obs.Members)
	}
}
