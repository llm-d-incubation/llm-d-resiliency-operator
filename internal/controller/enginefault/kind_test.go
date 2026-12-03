// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

//nolint:testpackage // The fake clock places the deadlines exactly.
package enginefault

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/llm-d/llm-d-resiliency-operator/internal/engine"
	"github.com/llm-d/llm-d-resiliency-operator/internal/workload"
)

// kindRecorder keeps the reset reasons; telemetry imports this package, so the test cannot use it.
type kindRecorder struct{ resetReasons []ResetReason }

func (*kindRecorder) Stepped(*Record, error)                             {}
func (*kindRecorder) PhaseChanged(Phase, Phase, string)                  {}
func (*kindRecorder) IncidentOpened(*Incident)                           {}
func (*kindRecorder) ReconfigStarted(*engine.Reconfig, *engine.Plan)     {}
func (*kindRecorder) ReconfigFinished(*engine.Reconfig, engine.Progress) {}
func (*kindRecorder) PodResetRequested([]workload.PodRef, error)         {}
func (*kindRecorder) ReleaseRequested([]workload.PodRef, error)          {}
func (*kindRecorder) SaveFailed(error)                                   {}
func (*kindRecorder) IncidentClosed(*Incident)                           {}
func (*kindRecorder) WouldDo(string, string, string)                     {}
func (*kindRecorder) Ready() error                                       { return nil }

func (recorder *kindRecorder) ResetAllRequested(reason ResetReason, _ []workload.PodRef) {
	recorder.resetReasons = append(recorder.resetReasons, reason)
}

type kindWorkload struct {
	pods        []workload.Pod
	resets      int
	resetAlls   int
	resetPods   []workload.PodRef
	ports       map[string][]int
	activeCalls int
}

func kindPods() []workload.Pod {
	return []workload.Pod{
		{Name: "p0", UID: "u0", Identity: "p0", State: workload.PodReady},
		{Name: "p1", UID: "u1", Identity: "p1", State: workload.PodReady},
	}
}

func (wl *kindWorkload) Discover(context.Context) (workload.Group, error) {
	return workload.Group{Pods: slices.Clone(wl.pods)}, nil
}

func (wl *kindWorkload) Reset(_ context.Context, pods []workload.PodRef) error {
	wl.resets++
	wl.resetPods = append(wl.resetPods, pods...)
	return nil
}

func (wl *kindWorkload) ResetAll(_ context.Context, pods []workload.PodRef) error {
	wl.resetAlls++
	wl.resetPods = append(wl.resetPods, pods...)
	return nil
}

func (wl *kindWorkload) Release(context.Context, []workload.PodRef) error {
	return workload.ErrUnsupported
}

func (wl *kindWorkload) SetActivePorts(_ context.Context, pod workload.PodRef, ports []int) error {
	if wl.ports == nil {
		wl.ports = map[string][]int{}
	}
	wl.ports[pod.UID] = slices.Clone(ports)
	wl.activeCalls++
	for index := range wl.pods {
		if wl.pods[index].UID == pod.UID {
			wl.pods[index].ActivePorts = slices.Clone(ports)
			wl.pods[index].ActivePortsSet = true
		}
	}
	return nil
}

// kindEngine serves two members and lets the test script what happens while a reconfig runs.
type kindEngine struct {
	dead          bool
	progress      engine.Progress
	verify        error
	probes        int
	applies       []engine.Reconfig
	verifies      int
	verified      []engine.MemberID
	progressCalls int
}

func (eng *kindEngine) Capabilities() engine.Capabilities { return engine.Capabilities{} }

func (eng *kindEngine) Observe(_ context.Context, pods []workload.Pod) engine.Observation {
	obs := engine.Observation{Members: make([]engine.Member, 0, len(pods))}
	for index := range pods {
		pod := &pods[index]
		member := engine.Member{
			Pod: workload.PodRef{Name: pod.Name, UID: pod.UID}, PodIdentity: pod.Identity,
			Name: fmt.Sprintf("m%d", index), Port: 8000 + index, Serving: true,
		}
		if eng.dead && index == 1 {
			member.Serving, member.Terminal = false, true
		}
		obs.Members = append(obs.Members, member)
	}
	return obs
}

func (eng *kindEngine) Probe(context.Context, engine.Observation) error {
	eng.probes++
	return nil
}

//nolint:gocritic // The interface passes the reconfig by value.
func (eng *kindEngine) Apply(_ context.Context, _ engine.Observation, reconfig engine.Reconfig) ([]engine.Acceptance, error) {
	eng.applies = append(eng.applies, reconfig)
	acceptances := make([]engine.Acceptance, 0, len(reconfig.Participants))
	for _, id := range reconfig.Participants {
		acceptances = append(acceptances, engine.Acceptance{Member: id, Accepted: true})
	}
	return acceptances, nil
}

func (eng *kindEngine) Verify(_ context.Context, _ engine.Observation, members []engine.MemberID) error {
	eng.verifies++
	eng.verified = slices.Clone(members)
	return eng.verify
}

func (eng *kindEngine) Plan(obs engine.Observation, admitted, _ []engine.MemberID) engine.Plan {
	var alive, dead []engine.MemberID
	for _, member := range obs.Members {
		if !slices.Contains(admitted, member.ID()) {
			continue
		}
		if member.Terminal {
			dead = append(dead, member.ID())
		} else {
			alive = append(alive, member.ID())
		}
	}
	switch {
	case len(dead) == 0 && len(alive) == len(admitted):
		return engine.Plan{Kind: engine.Healthy, Reason: "all serve"}
	case len(alive) == 0:
		return engine.Plan{Kind: engine.Unrecoverable, Reason: "no admitted member serves"}
	}
	return engine.Plan{Kind: engine.Change, Participants: alive, Remove: dead, Reason: "remove dead"}
}

func (eng *kindEngine) Progress(engine.Observation, engine.Reconfig) engine.Progress {
	eng.progressCalls++
	return eng.progress
}

type kindJournal struct {
	data    []byte
	version string
}

//nolint:gocritic // The contract returns the record, its version and an error.
func (store *kindJournal) Load(context.Context) ([]byte, string, error) {
	return store.data, store.version, nil
}

func (store *kindJournal) Save(_ context.Context, data []byte, _ string) (string, error) {
	store.data = data
	return store.version, nil
}

type kindClock struct{ at time.Time }

func (clock *kindClock) Now() time.Time { return clock.at }

func (clock *kindClock) advance(by time.Duration) { clock.at = clock.at.Add(by) }

func (clock *kindClock) set(at time.Time) { clock.at = at }

func kindStart() time.Time { return time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC) }

func kindConfig() Config {
	config := Defaults()
	config.PollInterval = time.Second
	config.DiagnosisTimeout = time.Hour
	config.ApplyTimeout = 10 * time.Second
	config.VerifyTimeout = 30 * time.Second
	config.UnseenTimeout = 0
	return config
}

type kindHarness struct {
	t        *testing.T
	wl       *kindWorkload
	eng      *kindEngine
	store    *kindJournal
	clock    *kindClock
	recorder *kindRecorder
	fsm      *controller
	config   Config
}

func newKindHarness(t *testing.T, data []byte) *kindHarness {
	t.Helper()
	harness := &kindHarness{
		t: t, wl: &kindWorkload{pods: kindPods()}, eng: &kindEngine{}, store: &kindJournal{data: data},
		clock: &kindClock{at: kindStart()}, recorder: &kindRecorder{}, config: kindConfig(),
	}
	fsm, err := load(t.Context(), harness.wl, harness.eng, harness.store,
		harness.recorder, harness.config, harness.clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	harness.fsm = fsm
	return harness
}

func (harness *kindHarness) step() Record {
	harness.t.Helper()
	if err := harness.fsm.Step(harness.t.Context()); err != nil {
		harness.t.Fatalf("step: %v", err)
	}
	return harness.record()
}

func (harness *kindHarness) record() Record {
	harness.t.Helper()
	var record Record
	if err := json.Unmarshal(harness.store.data, &record); err != nil {
		harness.t.Fatal(err)
	}
	return record
}

// toReconfig serves, kills the second member, and returns the record with the removal in flight.
func (harness *kindHarness) toReconfig() Record {
	harness.t.Helper()
	if record := harness.step(); record.Phase != Serving {
		harness.t.Fatalf("phase %s, want serving", record.Phase)
	}
	harness.eng.dead = true
	for range 3 {
		harness.clock.advance(harness.config.PollInterval)
		harness.step()
	}
	record := harness.record()
	if record.Reconfig == nil || len(harness.eng.applies) != 1 {
		harness.t.Fatalf("reconfig %v, applies %d, want one in flight", record.Reconfig, len(harness.eng.applies))
	}
	return record
}

func TestActivePortsFollowAdmission(t *testing.T) {
	t.Parallel()
	obs := engine.Observation{Members: []engine.Member{
		{Pod: workload.PodRef{UID: "u0"}, PodIdentity: "p0", Name: "m0", Port: 8000},
		{Pod: workload.PodRef{UID: "u0"}, PodIdentity: "p0", Name: "m1", Port: 8001, Unknown: true},
		{Pod: workload.PodRef{UID: "u1"}, PodIdentity: "p1", Name: "m2", Port: 8000},
		{Pod: workload.PodRef{UID: "u1"}, PodIdentity: "p1", Name: "m3", Port: 8001},
		{Pod: workload.PodRef{UID: "u2"}, PodIdentity: "p2", Name: "m4"},
	}}
	members := map[engine.MemberID]MemberState{
		"m0@p0": Admitted,
		"m1@p0": Admitted,
		"m2@p1": Candidate,
		"m3@p1": Excluded,
		"m4@p2": Admitted,
	}
	ports := activePorts(obs, members)
	if len(ports) != 1 || !slices.Equal(ports["u0"], []int{8000, 8001}) {
		t.Fatalf("ports %v, want only the admitted members with a port", ports)
	}
}

func TestActivePortsDropExcludedMembers(t *testing.T) {
	t.Parallel()
	harness := newKindHarness(t, nil)
	harness.toReconfig()
	if !slices.Equal(harness.wl.ports["u0"], []int{8000}) || !slices.Equal(harness.wl.ports["u1"], []int{8001}) {
		t.Fatalf("ports during recovery %v, want both admitted members", harness.wl.ports)
	}

	harness.eng.progress = engine.Progress{State: engine.Succeeded, Reason: "serving"}
	harness.clock.advance(harness.config.PollInterval)
	record := harness.step()
	if record.Members["m1@p1"] != Excluded {
		t.Fatalf("members %v, want m1 excluded", record.Members)
	}
	if !slices.Equal(harness.wl.ports["u0"], []int{8000}) {
		t.Fatalf("survivor ports %v, want 8000", harness.wl.ports["u0"])
	}
	if len(harness.wl.ports["u1"]) != 0 {
		t.Fatalf("excluded member's pod still has ports %v", harness.wl.ports["u1"])
	}

	calls := harness.wl.activeCalls
	harness.clock.advance(harness.config.PollInterval)
	harness.step()
	if harness.wl.activeCalls != calls {
		t.Fatalf("steady poll made %d active-port calls, want none", harness.wl.activeCalls-calls)
	}
}

func TestReconfigHangsResetsAtApplyDeadline(t *testing.T) {
	t.Parallel()
	harness := newKindHarness(t, nil)
	record := harness.toReconfig()
	if harness.eng.probes != 1 {
		t.Fatalf("probes %d, want 1", harness.eng.probes)
	}
	sent := record.ReconfigSince
	harness.eng.progress = engine.Progress{State: engine.Running, Reason: "rendezvous"}

	harness.clock.set(sent.Add(harness.config.ApplyTimeout - harness.config.PollInterval))
	record = harness.step()
	if harness.wl.resetAlls != 0 || record.Reconfig == nil {
		t.Fatalf("reset before the deadline: %d resets, reconfig %v", harness.wl.resetAlls, record.Reconfig)
	}

	harness.clock.set(sent.Add(harness.config.ApplyTimeout))
	record = harness.step()
	if harness.wl.resetAlls != 0 || record.Reconfig == nil {
		t.Fatalf("reset at the deadline: %d resets, reconfig %v", harness.wl.resetAlls, record.Reconfig)
	}

	harness.clock.set(sent.Add(harness.config.ApplyTimeout + harness.config.PollInterval))
	record = harness.step()
	if harness.wl.resetAlls != 1 {
		t.Fatalf("resets %d, want 1 one poll after the deadline", harness.wl.resetAlls)
	}
	if !slices.Equal(harness.recorder.resetReasons, []ResetReason{ResetApplyDeadline}) {
		t.Fatalf("reset reasons %v, want %s", harness.recorder.resetReasons, ResetApplyDeadline)
	}
	if record.Phase != Starting || !strings.HasPrefix(record.Reason, string(ResetApplyDeadline)+": ") {
		t.Fatalf("phase %s, reason %q", record.Phase, record.Reason)
	}
	if len(record.Members) != 0 || record.Reconfig != nil {
		t.Fatalf("members %v, reconfig %v", record.Members, record.Reconfig)
	}
	for uid, pod := range record.Pods {
		if !pod.Removing {
			t.Fatalf("pod %s is not Removing", uid)
		}
	}
	if len(harness.wl.resetPods) != 2 {
		t.Fatalf("reset pods %v, want both", harness.wl.resetPods)
	}
}

func TestVerifyFailureResetsAfterVerifyTimeout(t *testing.T) {
	t.Parallel()
	harness := newKindHarness(t, nil)
	harness.toReconfig()
	harness.eng.progress = engine.Progress{State: engine.Succeeded, Reason: "serving"}
	harness.eng.verify = errors.New("m0@p0: generated 5 tokens, want 8")

	harness.clock.advance(harness.config.PollInterval)
	record := harness.step()
	if record.Phase != Serving {
		t.Fatalf("phase %s, want serving while the check retries", record.Phase)
	}
	if record.Incident == nil {
		t.Fatal("the incident closed before the check passed")
	}
	if !slices.Equal(record.Verifying, []engine.MemberID{"m0@p0"}) {
		t.Fatalf("verifying %v, want the participant only", record.Verifying)
	}
	if record.VerifyFailedSince.IsZero() {
		t.Fatal("the first failure was not recorded")
	}
	if harness.wl.resetAlls != 0 {
		t.Fatalf("resets %d during the first failure", harness.wl.resetAlls)
	}
	if !slices.Equal(harness.eng.verified, []engine.MemberID{"m0@p0"}) {
		t.Fatalf("verified %v, want the participant only", harness.eng.verified)
	}

	failedAt, verifies := record.VerifyFailedSince, harness.eng.verifies
	harness.clock.set(failedAt.Add(harness.config.VerifyTimeout - harness.config.PollInterval))
	record = harness.step()
	if harness.wl.resetAlls != 0 || harness.eng.verifies != verifies+1 {
		t.Fatalf("resets %d, verifies %d, want a retry and no reset", harness.wl.resetAlls, harness.eng.verifies)
	}
	if !record.VerifyFailedSince.Equal(failedAt) {
		t.Fatalf("first failure moved from %v to %v", failedAt, record.VerifyFailedSince)
	}

	harness.clock.set(failedAt.Add(harness.config.VerifyTimeout))
	record = harness.step()
	if harness.wl.resetAlls != 1 {
		t.Fatalf("resets %d, want 1 at the verify timeout", harness.wl.resetAlls)
	}
	if !slices.Equal(harness.recorder.resetReasons, []ResetReason{ResetVerifyFailed}) {
		t.Fatalf("reset reasons %v, want %s", harness.recorder.resetReasons, ResetVerifyFailed)
	}
	if record.Phase != Starting || !strings.HasPrefix(record.Reason, string(ResetVerifyFailed)+": ") {
		t.Fatalf("phase %s, reason %q", record.Phase, record.Reason)
	}
}

// takeoverRecord is the journal a leader leaves behind mid-reconfig. The saved record is the same whether the
// old leader died before or after Apply; only the members' own state tells the two apart.
func takeoverRecord(t *testing.T, now time.Time, acceptances []engine.Acceptance) []byte {
	t.Helper()
	data, err := json.Marshal(&Record{
		Phase: Recovering, Since: now, Reason: "remove dead",
		Pods: map[string]PodRecord{
			"u0": {Name: "p0", Identity: "p0"},
			"u1": {Name: "p1", Identity: "p1"},
		},
		Members: map[engine.MemberID]MemberState{"m0@p0": Admitted, "m1@p1": Admitted},
		Reconfig: &engine.Reconfig{
			ID: "iro-ft-fixed", Participants: []engine.MemberID{"m0@p0"}, Remove: []engine.MemberID{"m1@p1"},
		},
		ReconfigSince: now,
		Acceptances:   acceptances,
	})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestNewLeaderResendsUnconfirmedReconfig(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		applied bool
	}{
		{name: "killed before Apply"},
		{name: "killed after Apply, before the acceptances were saved", applied: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			harness := newKindHarness(t, takeoverRecord(t, kindStart(), nil))
			harness.eng.dead = true
			harness.eng.progress = engine.Progress{State: engine.NotStarted, Reason: "no member has it"}
			if tt.applied {
				harness.eng.applies = append(harness.eng.applies, engine.Reconfig{
					ID: "iro-ft-fixed", Participants: []engine.MemberID{"m0@p0"}, Remove: []engine.MemberID{"m1@p1"},
				})
			}

			record := harness.step()
			want := 1
			if tt.applied {
				want = 2
			}
			if len(harness.eng.applies) != want {
				t.Fatalf("applies %v, want %d", harness.eng.applies, want)
			}
			for _, reconfig := range harness.eng.applies {
				if reconfig.ID != "iro-ft-fixed" {
					t.Fatalf("applied reconfig %q, want the saved ID", reconfig.ID)
				}
			}
			if record.Reconfig == nil || record.Reconfig.ID != "iro-ft-fixed" {
				t.Fatalf("reconfig %v, want the same ID in flight", record.Reconfig)
			}
			if len(record.Acceptances) == 0 {
				t.Fatal("the resend did not save acceptances")
			}
			if harness.wl.resetAlls != 0 {
				t.Fatalf("the new leader reset the group")
			}

			harness.eng.progress = engine.Progress{State: engine.Succeeded, Reason: "serving"}
			harness.clock.advance(harness.config.PollInterval)
			record = harness.step()
			if record.Phase != Serving || record.Members["m1@p1"] != Excluded || record.Reconfig != nil {
				t.Fatalf("phase %s, members %v, reconfig %v", record.Phase, record.Members, record.Reconfig)
			}
			if len(harness.eng.applies) != want {
				t.Fatalf("applies %v after the reconfig finished, want %d", harness.eng.applies, want)
			}
			if harness.wl.resets != 0 || harness.wl.resetAlls != 0 {
				t.Fatalf("resets %d, reset alls %d", harness.wl.resets, harness.wl.resetAlls)
			}
		})
	}
}

func TestNewLeaderWatchesConfirmedReconfig(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name     string
		progress engine.Progress
	}{
		{name: "reports Running", progress: engine.Progress{State: engine.Running, Reason: "rendezvous"}},
		{name: "reports NotStarted", progress: engine.Progress{State: engine.NotStarted, Reason: "no member has it"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			accepted := []engine.Acceptance{{Member: "m0@p0", Accepted: true}}
			harness := newKindHarness(t, takeoverRecord(t, kindStart(), accepted))
			harness.eng.dead = true
			harness.eng.progress = tt.progress

			record := harness.step()
			if len(harness.eng.applies) != 0 {
				t.Fatalf("applies %v with acceptances saved", harness.eng.applies)
			}
			if harness.eng.progressCalls == 0 {
				t.Fatal("the new leader did not follow Progress")
			}
			if record.Reconfig == nil || len(record.Acceptances) == 0 {
				t.Fatalf("reconfig %v, acceptances %v", record.Reconfig, record.Acceptances)
			}
			if harness.wl.resetAlls != 0 {
				t.Fatalf("the new leader reset the group")
			}

			harness.eng.progress = engine.Progress{State: engine.Succeeded, Reason: "serving"}
			harness.clock.advance(harness.config.PollInterval)
			record = harness.step()
			if record.Phase != Serving || record.Members["m1@p1"] != Excluded || record.Reconfig != nil {
				t.Fatalf("phase %s, members %v, reconfig %v", record.Phase, record.Members, record.Reconfig)
			}
			if !slices.Equal(harness.eng.verified, []engine.MemberID{"m0@p0"}) {
				t.Fatalf("verified %v, want the participant only", harness.eng.verified)
			}
			if len(harness.eng.applies) != 0 {
				t.Fatalf("applies %v after the reconfig finished", harness.eng.applies)
			}
		})
	}
}
