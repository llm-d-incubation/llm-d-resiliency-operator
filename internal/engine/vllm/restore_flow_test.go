// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

//nolint:testpackage // The flow drives the vLLM test fleet through the real controller.
package vllm

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginefault"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine"
	"github.com/llm-d/llm-d-resiliency-operator/internal/telemetry"
	"github.com/llm-d/llm-d-resiliency-operator/internal/workload"
)

type testTransport func(*http.Request) (*http.Response, error)

func (transport testTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return transport(req)
}

func TestUnverifiedPodLayoutBlocksRecovery(t *testing.T) {
	t.Parallel()
	for _, phase := range []enginefault.Phase{enginefault.Starting, enginefault.Serving} {
		t.Run(string(phase), func(t *testing.T) {
			t.Parallel()
			run := newFlow(t)
			eng := run.fleet.eng
			eng.options.ScaleUpSize, eng.options.LauncherPort = 4, 9256
			upstream := eng.client.Transport
			eng.client.Transport = testTransport(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path != "/ranks/3" {
					return upstream.RoundTrip(req)
				}
				response := httptest.NewRecorder()
				reply(response, map[string]any{
					"pod_uid": "uid3", "rank": 3, "size": 4,
					"local_dp_size": 2, "state": "started", "request_id": "initial",
				})
				return response.Result(), nil
			})
			if phase == enginefault.Starting {
				run.store = &memoryJournal{}
			} else {
				run.fault(3)
			}
			config := enginefault.Defaults()
			config.DiagnosisTimeout = time.Hour
			fsm, err := enginefault.New(t.Context(), run.wl, eng, run.store, telemetry.New(logr.Discard(), 0), config)
			if err != nil {
				t.Fatal(err)
			}
			for range 4 {
				err = fsm.Step(t.Context())
				if err == nil || !strings.Contains(err.Error(), "uid3") || !strings.Contains(err.Error(), "local DP") {
					t.Fatalf("want layout error for uid3, got %v", err)
				}
			}
			if record := run.store.record(t); (phase == enginefault.Starting && record.Phase != phase) || record.Reconfig != nil ||
				run.wl.resetCall != 0 || run.wl.resetAll != 0 || len(run.sim.applies) != 0 {
				t.Fatalf("acted on unverified layout: %+v", record)
			}
		})
	}
}

func TestPreviouslyVerifiedLayoutSurvivesLauncherOutage(t *testing.T) {
	t.Parallel()
	run := newFlow(t)
	eng := run.fleet.eng
	eng.options.ScaleUpSize, eng.options.LauncherPort = 4, 9256
	run.wl.replace = func(_ []workload.PodRef) error { return nil }
	run.until("verified Pod inventory", func(r enginefault.Record) bool { return len(r.VerifiedLayouts) == 4 })
	upstream := eng.client.Transport
	eng.client.Transport = testTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/ranks/3" {
			response := httptest.NewRecorder()
			response.WriteHeader(http.StatusServiceUnavailable)
			return response.Result(), nil
		}
		return upstream.RoundTrip(req)
	})
	config := enginefault.Defaults()
	config.PollInterval = time.Millisecond
	fsm, err := enginefault.New(t.Context(), run.wl, eng, run.store, telemetry.New(logr.Discard(), 0), config)
	if err != nil {
		t.Fatal(err)
	}
	run.fsm = fsm
	run.fault(3)
	run.until("verified survivors and replacement", func(r enginefault.Record) bool {
		return r.Incident != nil && !r.Incident.ServingRestored.IsZero() && run.wl.resetCall == 1
	})
	if run.wl.resetAll != 0 {
		t.Fatal("group reset after transient launcher failure")
	}
}

func TestContradictoryLayoutRevokesSavedDelete(t *testing.T) {
	t.Parallel()
	run := newFlow(t)
	eng := run.fleet.eng
	eng.options.ScaleUpSize, eng.options.LauncherPort = 4, 9256
	saved := run.until("verified Pod inventory", func(r enginefault.Record) bool { return len(r.VerifiedLayouts) == 4 })
	pod := saved.Pods["uid3"]
	pod.Removing = true
	saved.Pods["uid3"] = pod
	saved.Members[four[3]] = enginefault.Excluded
	run.fleet.ranks[3].set("dead", nil)
	data, err := json.Marshal(saved)
	if err != nil {
		t.Fatal(err)
	}
	run.store.data = data
	upstream := eng.client.Transport
	unavailable := false
	eng.client.Transport = testTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/ranks/3" {
			return upstream.RoundTrip(req)
		}
		response := httptest.NewRecorder()
		if unavailable {
			response.WriteHeader(http.StatusServiceUnavailable)
		} else {
			reply(response, map[string]any{
				"pod_uid": "uid3", "rank": 3, "size": 4,
				"local_dp_size": 2, "state": "started", "request_id": "initial",
			})
		}
		return response.Result(), nil
	})
	for range 2 {
		fsm, err := enginefault.New(t.Context(), run.wl, eng, run.store, telemetry.New(logr.Discard(), 0), enginefault.Defaults())
		if err != nil {
			t.Fatal(err)
		}
		if err = fsm.Step(t.Context()); err == nil || !strings.Contains(err.Error(), "uid3") {
			t.Fatalf("want layout error, got %v", err)
		}
		if run.wl.resetCall != 0 || run.wl.resetAll != 0 || run.store.record(t).VerifiedLayouts["uid3"] != "" {
			t.Fatal("replayed a saved delete or retained the contradicted layout")
		}
		unavailable = true
	}
}

func TestUnverifiedLayoutPreservesGroupReset(t *testing.T) {
	t.Parallel()
	for _, exclusion := range []bool{false, true} {
		t.Run(fmt.Sprintf("exclusion=%t", exclusion), func(t *testing.T) {
			t.Parallel()
			run := newFlow(t)
			eng := run.fleet.eng
			eng.options.ScaleUpSize, eng.options.LauncherPort = 4, 9256
			upstream := eng.client.Transport
			eng.client.Transport = testTransport(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path != "/ranks/3" {
					return upstream.RoundTrip(req)
				}
				response := httptest.NewRecorder()
				response.WriteHeader(http.StatusServiceUnavailable)
				return response.Result(), nil
			})
			if exclusion {
				saved := run.store.record(t)
				saved.Members[four[3]] = enginefault.Excluded
				data, err := json.Marshal(saved)
				if err != nil {
					t.Fatal(err)
				}
				run.store.data = data
			} else {
				run.fault(3)
			}
			config := enginefault.Defaults()
			config.DiagnosisTimeout = time.Nanosecond
			fsm, err := enginefault.New(t.Context(), run.wl, eng, run.store, telemetry.New(logr.Discard(), 0), config)
			if err != nil {
				t.Fatal(err)
			}
			run.fsm = fsm
			run.until("group reset without a per-Pod action", func(_ enginefault.Record) bool { return run.wl.resetAll == 1 })
			if run.wl.resetCall != 0 || len(run.sim.applies) != 0 {
				t.Fatal("sent a membership change or per-Pod reset without layout verification")
			}
		})
	}
}

func TestUnverifiedReplacementWaitsAtReducedCapacity(t *testing.T) {
	t.Parallel()
	run := newFlow(t)
	eng := run.fleet.eng
	eng.options.ScaleUpSize, eng.options.LauncherPort = 4, 9256
	original := run.wl.pods[3]
	replacement := original
	replacement.UID, replacement.Identity = "replacement", "new-process"
	run.wl.replace = func(_ []workload.PodRef) error {
		run.wl.pods[3] = replacement
		return nil
	}
	run.fault(3)
	reduced := run.until("replacement requested", func(r enginefault.Record) bool {
		return r.Incident != nil && !r.Incident.ServingRestored.IsZero() && run.wl.resetCall == 1
	})
	worker := run.fleet.ranks[3]
	worker.down = true
	upstream := eng.client.Transport
	eng.client.Transport = testTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/ranks/3" {
			return upstream.RoundTrip(req)
		}
		if req.Method != http.MethodGet {
			t.Errorf("unexpected launch on unverified replacement: %s", req.Method)
		}
		response := httptest.NewRecorder()
		reply(response, map[string]any{
			"pod_uid": replacement.UID, "rank": 3, "size": 4,
			"local_dp_size": 2, "state": "standby",
		})
		return response.Result(), nil
	})
	for range 4 {
		if err := run.fsm.Step(t.Context()); err == nil || !strings.Contains(err.Error(), "local DP size") {
			t.Fatal(err)
		}
	}
	got := run.store.record(t)
	if got.Phase != enginefault.Serving || got.Reconfig != nil || got.Incident == nil ||
		got.Incident.ID != reduced.Incident.ID || len(got.Incident.Reconfigs) != 1 ||
		len(run.sim.applies) != 3 || run.wl.resetCall != 1 || run.wl.resetAll != 0 {
		t.Fatalf("unverified replacement disturbed reduced group: %+v", got)
	}
}

func TestRecoveryResumesPartialAdmission(t *testing.T) {
	t.Parallel()
	run := newFlow(t)
	eng := run.fleet.eng
	eng.options.ScaleUpSize, eng.options.LauncherPort = 4, 9256
	replacement := run.wl.pods[3]
	replacement.UID, replacement.Identity = "new-worker", "new-process"
	run.wl.replace = func(pods []workload.PodRef) error {
		if len(pods) != 1 || pods[0].UID != "uid3" {
			t.Fatalf("unexpected replacement: %v", pods)
		}
		run.wl.pods = run.wl.pods[:3]
		return nil
	}
	run.fault(3)
	reduced := run.until("verified survivors and replacement requested", func(record enginefault.Record) bool {
		return record.Incident != nil && !record.Incident.ServingRestored.IsZero() && run.wl.resetCall == 1
	})
	restart := func() {
		config := enginefault.Defaults()
		config.PollInterval = time.Millisecond
		fsm, err := enginefault.New(t.Context(), run.wl, eng, run.store, telemetry.New(logr.Discard(), time.Minute), config)
		if err != nil {
			t.Fatal(err)
		}
		run.fsm = fsm
	}
	restart()
	for range 4 {
		if err := run.fsm.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
		waiting := run.store.record(t)
		if waiting.Phase != enginefault.Serving || waiting.Incident == nil ||
			waiting.Incident.ID != reduced.Incident.ID || waiting.Reconfig != nil {
			t.Fatalf("group waiting for replacement: %+v", waiting)
		}
	}
	worker := run.fleet.ranks[3]
	worker.down = true
	run.wl.pods = append(run.wl.pods, replacement)
	upstream := eng.client.Transport
	var mu sync.Mutex
	var launchID string
	posted := false
	eng.client.Transport = testTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Port() != "9256" || req.URL.Path != "/ranks/3" {
			return upstream.RoundTrip(req)
		}
		response := httptest.NewRecorder()
		mu.Lock()
		defer mu.Unlock()
		switch {
		case req.URL.Path != "/ranks/3":
			response.WriteHeader(http.StatusNotFound)
		case req.Method == http.MethodGet:
			state := "standby"
			if launchID != "" {
				state = "started"
			}
			rank := 3
			reply(response, launcherStatus{UID: replacement.UID, Rank: &rank, Size: 4, LocalDPSize: 1, State: state, RequestID: launchID})
		case !posted:
			posted = true
			response.WriteHeader(http.StatusServiceUnavailable)
		default:
			var request struct {
				ID string `json:"request_id"`
			}
			data, err := io.ReadAll(req.Body)
			if err != nil || json.Unmarshal(data, &request) != nil || request.ID == "" {
				t.Errorf("invalid launch body %s: %v", data, err)
			}
			launchID = request.ID
			for _, r := range run.fleet.ranks[:3] {
				r.set("healthy", map[string]any{"ft_state": "completed", "last_ft_request_id": launchID})
			}
			worker.mu.Lock()
			worker.down = false
			worker.mu.Unlock()
			worker.set("healthy", nil)
			response.WriteHeader(http.StatusAccepted)
		}
		return response.Result(), nil
	})
	for _, r := range run.fleet.ranks[:3] {
		r.onApply = func(fake *fakeRank, payload map[string]any) {
			fake.set("healthy", map[string]any{"ft_state": "recovering", "last_ft_request_id": payload["request_id"]})
		}
	}
	partial := run.until("launcher unavailable after survivor acceptance", func(record enginefault.Record) bool {
		return record.Reconfig != nil && strings.Contains(record.Reason, "dispatch pending")
	})
	restart()
	result := run.until("same incident restored", func(record enginefault.Record) bool {
		return served(&record) && record.LastIncident != nil
	})
	inc := result.LastIncident
	if inc.ID != reduced.Incident.ID || inc.Outcome != enginefault.Recovered || inc.TargetMembers != 4 ||
		inc.ServingRestored != reduced.Incident.ServingRestored || !inc.CapacityRestored.After(inc.ServingRestored) ||
		len(inc.Reconfigs) != 2 || inc.Reconfigs[1].Reconfig.ID != partial.Reconfig.ID || launchID != partial.Reconfig.ID ||
		run.wl.resetAll != 0 || run.wl.resetCall != 1 {
		t.Fatalf("unexpected restored incident: %+v", inc)
	}
	for _, rank := range run.fleet.ranks[:3] {
		if len(rank.applied) != 2 {
			t.Fatalf("survivor received duplicate instructions: %v", rank.applied)
		}
	}
}

func TestUnsupportedReplacementClosesShrunk(t *testing.T) {
	t.Parallel()
	run := newFlow(t)
	run.fleet.eng.options.ScaleUpSize = 4
	run.fault(3)
	record := run.until("unsupported replacement", kept("dp3@id3"))
	inc := record.LastIncident
	if inc == nil || inc.Outcome != enginefault.Shrunk || inc.ServingRestored.IsZero() ||
		!inc.CapacityRestored.IsZero() || run.wl.resetAll != 0 {
		t.Fatalf("unexpected incident: %+v", inc)
	}
}

func TestReplacementDisappearsAcrossRestart(t *testing.T) {
	t.Parallel()
	for _, pending := range []bool{true, false} {
		t.Run(fmt.Sprintf("awaitingDispatch=%t", pending), func(t *testing.T) {
			t.Parallel()
			run := newFlow(t)
			run.fleet.eng.options.ScaleUpSize = 4
			run.wl.replace = func(_ []workload.PodRef) error {
				run.wl.pods = run.wl.pods[:3]
				return nil
			}
			run.fault(3)
			record := run.until("waiting for replacement", func(r enginefault.Record) bool {
				return run.wl.resetCall == 1 && r.Incident != nil && !r.Incident.ServingRestored.IsZero()
			})
			record.Reconfig = &engine.Reconfig{ID: "previous-grow", Participants: four[:3], Add: ids("dp3@lost")}
			record.ReconfigSince = time.Now().Add(-time.Hour)
			record.AwaitingDispatch = pending
			record.Pods["lost"] = enginefault.PodRecord{Name: "lws-3", Identity: "lost"}
			record.Members["dp3@lost"] = enginefault.Candidate
			data, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			_, version, err := run.store.Load(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err = run.store.Save(t.Context(), data, version); err != nil {
				t.Fatal(err)
			}
			run.fsm, err = enginefault.New(t.Context(), run.wl, run.fleet.eng, run.store,
				telemetry.New(logr.Discard(), 0), enginefault.Defaults())
			if err != nil {
				t.Fatal(err)
			}
			if err = run.fsm.Step(t.Context()); err != nil {
				t.Fatal(err)
			}
			end := run.store.record(t)
			if pending {
				if end.Reconfig != nil || end.Incident == nil || end.Incident.ID != record.Incident.ID || run.wl.resetAll != 0 {
					t.Fatalf("unissued request disturbed survivor: %+v", end)
				}
			} else if end.Phase != enginefault.Starting || run.wl.resetAll != 1 || end.LastIncident == nil ||
				end.LastIncident.Outcome != enginefault.Reset || !end.LastIncident.CapacityRestored.IsZero() {
				t.Fatalf("ambiguous request bypassed its deadline: %+v", end)
			}
		})
	}
}

func TestFullMembershipRecoveryVerifiesOnce(t *testing.T) {
	t.Parallel()
	for _, selfHeals := range []bool{false, true} {
		t.Run(fmt.Sprintf("selfHeals=%t", selfHeals), func(t *testing.T) {
			t.Parallel()
			run := newFlow(t)
			run.fleet.eng.options.ScaleUpSize = 4
			run.fault()
			run.until("incident opened", func(r enginefault.Record) bool { return r.Incident != nil })
			if selfHeals {
				for _, rank := range run.fleet.ranks {
					rank.set("healthy", nil)
				}
			}
			record := run.until("full membership verified", func(r enginefault.Record) bool { return served(&r) && r.LastIncident != nil })
			inc := record.LastIncident
			if inc.TargetMembers != 4 || inc.Outcome != enginefault.Recovered || inc.ServingRestored.IsZero() ||
				inc.ServingRestored != inc.CapacityRestored || run.wl.resetCall != 0 || run.wl.resetAll != 0 {
				t.Fatalf("full membership incident: %+v", inc)
			}
			for _, r := range run.fleet.ranks {
				if r.prompts != 1 {
					t.Errorf("rank %d verified %d times", r.rank, r.prompts)
				}
			}
		})
	}
}

func TestRestorationPolicyAfterFailover(t *testing.T) {
	t.Parallel()
	for _, mode := range []enginefault.CapacityRestore{enginefault.RestoreResetAll, enginefault.RestoreResetPod} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			run := newFlow(t)
			run.fleet.eng.options.ScaleUpSize = 4
			run.fault(3)
			reduced := run.until("verified shrink", func(r enginefault.Record) bool {
				return r.Incident != nil && !r.Incident.ServingRestored.IsZero()
			})
			config := enginefault.Defaults()
			config.CapacityRestore = mode
			config.CapacityWaitTimeout = time.Nanosecond
			fsm, err := enginefault.New(t.Context(), run.wl, run.fleet.eng, run.store, telemetry.New(logr.Discard(), 0), config)
			if err != nil {
				t.Fatal(err)
			}
			run.fsm = fsm
			got := run.until("incident closes", func(r enginefault.Record) bool { return r.LastIncident != nil })
			want := enginefault.Shrunk
			if mode == enginefault.RestoreResetAll {
				want = enginefault.Reset
			}
			if got.LastIncident.ID != reduced.Incident.ID || got.LastIncident.Outcome != want || run.wl.resetCall != 0 ||
				(run.wl.resetAll == 1) != (want == enginefault.Reset) {
				t.Fatalf("unexpected incident or Pod action: %+v", got)
			}
		})
	}
}

func TestMismatchedTargetKeepsFailedPod(t *testing.T) {
	t.Parallel()
	run := newFlow(t)
	run.fleet.eng.options.ScaleUpSize = 6
	run.fault(3)
	run.until("failed worker kept", kept("dp3@id3"))
	if run.wl.resetCall != 0 || run.wl.resetAll != 0 {
		t.Fatal("replaced a Pod without a matching restoration target")
	}
}
