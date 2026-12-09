// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

//nolint:testpackage // The flow drives the vLLM test fleet through the real controller.
package vllm

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginefault"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine"
)

// sharedPod is four ranks in one Pod, started by a launcher that can restart one rank and launch it again.
type sharedPod struct {
	*flow
	mu     sync.Mutex
	gen    [4]int
	launch [4]string
	refuse bool
	calls  []string
}

func newSharedPod(t *testing.T) *sharedPod {
	t.Helper()
	pod := &sharedPod{flow: newFlowLayout(t, 1, 4), launch: [4]string{"initial", "initial", "initial", "initial"}}
	eng := pod.fleet.eng
	eng.options.ScaleUpSize, eng.options.LauncherPort = 4, 9256
	upstream := eng.client.Transport
	eng.client.Transport = testTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Port() != "9256" {
			return upstream.RoundTrip(req)
		}
		response := httptest.NewRecorder()
		pod.serve(response, req)
		return response.Result(), nil
	})
	for _, fake := range pod.fleet.ranks {
		fake.onApply = func(fake *fakeRank, payload map[string]any) {
			if payload["instruction"] == "scale_up" {
				fake.set("healthy", map[string]any{"ft_state": "recovering", "last_ft_request_id": payload["request_id"]})
				return
			}
			pod.sim.apply(fake, payload)
		}
	}
	return pod
}

func (pod *sharedPod) serve(w http.ResponseWriter, req *http.Request) {
	pod.mu.Lock()
	defer pod.mu.Unlock()
	number, action, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/ranks/"), "/")
	rank, err := strconv.Atoi(number)
	if err != nil || rank < 0 || rank >= 4 {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	var body struct {
		RequestID  string `json:"request_id"`
		Generation int    `json:"generation"`
	}
	if req.Method == http.MethodPost {
		pod.calls = append(pod.calls, req.URL.Path)
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	}
	fake := pod.fleet.ranks[rank]
	switch {
	case req.Method == http.MethodGet:
		state := "started"
		if pod.launch[rank] == "" {
			state = "standby"
		}
		reply(w, launcherStatus{
			UID: "uid0", Rank: &rank, Size: 4, State: state, RequestID: pod.launch[rank], Generation: pod.gen[rank],
		})
	case action == "restart" && pod.refuse:
		w.WriteHeader(http.StatusConflict)
	case action == "restart":
		if body.Generation == pod.gen[rank] {
			pod.gen[rank]++
			pod.launch[rank] = ""
			fake.mu.Lock()
			fake.down = true
			fake.mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	default:
		pod.launch[rank] = body.RequestID
		for other, survivor := range pod.fleet.ranks {
			if other != rank {
				survivor.set("healthy", map[string]any{"ft_state": "completed", "last_ft_request_id": body.RequestID})
			}
		}
		fake.mu.Lock()
		fake.down = false
		fake.mu.Unlock()
		fake.set("healthy", nil)
		w.WriteHeader(http.StatusAccepted)
	}
}

func (pod *sharedPod) posted() []string {
	pod.mu.Lock()
	defer pod.mu.Unlock()
	return slices.Clone(pod.calls)
}

func TestDeadRankRestartsInSharedPod(t *testing.T) {
	t.Parallel()
	pod := newSharedPod(t)
	pod.fault(3)
	record := pod.until("full capacity in the same Pod", func(r enginefault.Record) bool {
		return served(&r) && r.LastIncident != nil
	})
	inc := record.LastIncident
	if inc.Outcome != enginefault.Recovered || !slices.Equal(inc.Restarted, ids("dp3@id0")) || inc.CapacityRestored.IsZero() {
		t.Fatalf("unexpected incident: %+v", inc)
	}
	want := map[engine.MemberID]enginefault.MemberState{
		"dp0@id0": enginefault.Admitted, "dp1@id0": enginefault.Admitted, "dp2@id0": enginefault.Admitted,
		"dp3.1@id0": enginefault.Admitted,
	}
	if len(record.Members) != len(want) {
		t.Fatalf("members %v", record.Members)
	}
	for id, state := range want {
		if record.Members[id] != state {
			t.Fatalf("members %v", record.Members)
		}
	}
	if pod.wl.resetCall != 0 || pod.wl.resetAll != 0 {
		t.Fatalf("the Pod or the group was reset: Pod %d, group %d", pod.wl.resetCall, pod.wl.resetAll)
	}
	if calls := pod.posted(); !slices.Equal(calls, []string{"/ranks/3/restart", "/ranks/3"}) {
		t.Fatalf("launcher calls %v", calls)
	}
	for _, survivor := range pod.fleet.ranks[:3] {
		if len(survivor.applied) != 2 || survivor.applied[1]["instruction"] != "scale_up" {
			t.Fatalf("dp%d instructions %v", survivor.rank, survivor.applied)
		}
	}
}

func TestRefusedRestartLeavesSurvivorsServing(t *testing.T) {
	t.Parallel()
	pod := newSharedPod(t)
	pod.refuse = true
	pod.fault(3)
	record := pod.until("shrunk after one restart", func(r enginefault.Record) bool {
		return served(&r) && r.LastIncident != nil
	})
	for range 5 {
		if err := pod.fsm.Step(t.Context()); err != nil {
			t.Logf("step: %v", err)
		}
	}
	if inc := record.LastIncident; inc.Outcome != enginefault.Shrunk || !slices.Equal(inc.Restarted, ids("dp3@id0")) {
		t.Fatalf("unexpected incident: %+v", inc)
	}
	if calls := pod.posted(); !slices.Equal(calls, []string{"/ranks/3/restart"}) {
		t.Fatalf("restart was not bounded: %v", calls)
	}
	end := pod.store.record(t)
	for _, id := range ids("dp0@id0", "dp1@id0", "dp2@id0") {
		if end.Members[id] != enginefault.Admitted {
			t.Fatalf("members %v", end.Members)
		}
	}
	if !served(&end) || pod.wl.resetCall != 0 || pod.wl.resetAll != 0 {
		t.Fatalf("survivors were disturbed: %+v", end)
	}
}
