// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package vllm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"

	"github.com/llm-d/llm-d-resiliency-operator/internal/engine"
)

type launcherStatus struct {
	UID        string `json:"pod_uid"`
	Rank       *int   `json:"rank"`
	Size       int    `json:"size"`
	RequestID  string `json:"request_id"`
	State      string `json:"state"`
	Generation int    `json:"generation"`
}

func (eng *Engine) launcherAddress(r *rank) string {
	return net.JoinHostPort(r.PodIP, strconv.Itoa(eng.options.LauncherPort))
}

func (eng *Engine) readLauncher(ctx context.Context, r *rank) launcherStatus {
	ctx, cancel := context.WithTimeout(ctx, eng.options.Timeout)
	defer cancel()
	body, _, err := eng.call(ctx, http.MethodGet, eng.launcherAddress(r), "/ranks/"+strconv.Itoa(r.Rank), nil)
	var reply launcherStatus
	if err != nil || json.Unmarshal(body, &reply) != nil || reply.UID != r.PodUID ||
		reply.Rank == nil || *reply.Rank != r.Rank || reply.Size != eng.options.ScaleUpSize {
		return launcherStatus{}
	}
	return reply
}

func (r *rank) mergeLauncher(reply launcherStatus) {
	switch {
	case reply.State == "started" && reply.RequestID != "":
		r.LaunchID = reply.RequestID
	case reply.State == "dead" && reply.RequestID != "":
		r.LaunchID = reply.RequestID
	case reply.State == "standby" && reply.RequestID == "" && !r.Reached:
		r.Reached, r.Standby, r.Status = true, true, "standby"
	}
}

// restarts is on when IRO can restart one rank of a Pod whose other ranks keep serving.
func (eng *Engine) restarts() bool { return eng.options.ScaleUpSize > 0 && eng.options.RanksPerPod > 1 }

// Restart asks each rank's launcher to stop the old process and wait in standby under the next generation. The launcher
// ignores a restart for a generation it has already left, so a repeated call does nothing.
func (eng *Engine) Restart(ctx context.Context, observation engine.Observation, members []engine.MemberID) error {
	found := ranksOf(observation)
	var errs []error
	for _, id := range members {
		r := found[id]
		if r == nil {
			errs = append(errs, fmt.Errorf("restart %s: not observed", id))
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, eng.options.Timeout)
		payload := map[string]any{"pod_uid": r.PodUID, "generation": r.launcher.Generation}
		_, code, err := eng.call(callCtx, http.MethodPost, eng.launcherAddress(r), fmt.Sprintf("/ranks/%d/restart", r.Rank), payload)
		cancel()
		if err == nil && code != http.StatusOK {
			err = fmt.Errorf("HTTP %d, want 200", code)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("restart %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func (eng *Engine) growPlan(
	members map[engine.MemberID]*engine.Member, found ranks, survivors, candidates []engine.MemberID,
) engine.Plan {
	size := eng.options.ScaleUpSize
	if len(survivors) == 0 || len(survivors) >= size {
		return engine.Plan{}
	}
	occupied := make(map[int]bool, size)
	for _, id := range survivors {
		r := found[id]
		if r == nil || r.Rank < 0 || r.Rank >= size || occupied[r.Rank] || !r.serving() {
			return engine.Plan{}
		}
		occupied[r.Rank] = true
	}
	var add []engine.MemberID
	for _, id := range candidates {
		r, member := found[id], members[id]
		if r == nil || member == nil || !member.Joinable || !r.Standby || r.Rank < 0 || r.Rank >= size || occupied[r.Rank] {
			continue
		}
		add = append(add, id)
		occupied[r.Rank] = true
	}
	if len(occupied) != size {
		return engine.Plan{}
	}
	return engine.Plan{Kind: engine.Change, Participants: survivors, Add: add, Reason: "restore original DP capacity"}
}

//nolint:gocritic // The interface passes the reconfig by value.
func (eng *Engine) scaleUp(ctx context.Context, obs engine.Observation, reconfig engine.Reconfig) ([]engine.Acceptance, error) {
	found := ranksOf(obs)
	size := eng.options.ScaleUpSize
	if len(reconfig.Remove) != 0 || size == 0 || len(reconfig.Participants)+len(reconfig.Add) != size ||
		len(reconfig.Participants) == 0 || reconfig.ID == "" {
		return nil, errors.New("invalid scale-up membership or target")
	}
	occupied := map[int]bool{}
	for _, ids := range [][]engine.MemberID{reconfig.Participants, reconfig.Add} {
		for _, id := range ids {
			r := found[id]
			if r == nil || r.Rank < 0 || r.Rank >= size || occupied[r.Rank] {
				return nil, fmt.Errorf("invalid scale-up member %s", id)
			}
			occupied[r.Rank] = true
		}
	}
	progress := scaleUpProgress(obs, reconfig)
	switch progress.State {
	case engine.Succeeded:
		return nil, nil
	case engine.Running:
		return nil, fmt.Errorf("%w: %s", engine.ErrDispatchPending, progress.Reason)
	case engine.Failed:
		return nil, errors.New(progress.Reason)
	}
	var pending []engine.MemberID
	var observed []engine.Acceptance
	for _, id := range reconfig.Participants {
		if found[id].RequestID != reconfig.ID {
			pending = append(pending, id)
		} else {
			observed = append(observed, engine.Acceptance{Member: id, Accepted: true})
		}
	}
	acks, err := eng.instruct(ctx, found, reconfig.ID, pending, "scale_up", map[string]any{"new_data_parallel_size": size})
	acks = append(acks, observed...)
	if err != nil {
		return acks, fmt.Errorf("%w: %w", engine.ErrDispatchPending, err)
	}
	leader := lowest(found, reconfig.Participants)
	joins := make([]engine.Acceptance, len(reconfig.Add))
	var wg sync.WaitGroup
	for i, id := range reconfig.Add {
		r := found[id]
		joins[i] = engine.Acceptance{Member: id, Accepted: true}
		if r.LaunchID == reconfig.ID {
			continue
		}
		wg.Go(func() {
			callCtx, cancel := context.WithTimeout(ctx, eng.options.Timeout)
			defer cancel()
			payload := map[string]any{
				"pod_uid": r.PodUID, "request_id": reconfig.ID,
				"master_ip": leader.PodIP, "rpc_port": eng.options.DPRPCPort,
			}
			_, code, err := eng.call(callCtx, http.MethodPost, eng.launcherAddress(r), "/ranks/"+strconv.Itoa(r.Rank), payload)
			if err == nil && code != http.StatusAccepted {
				err = fmt.Errorf("HTTP %d, want 202", code)
			}
			if err != nil {
				joins[i] = engine.Acceptance{Member: id, Error: fmt.Sprintf("launch %s: %v", id, err)}
			}
		})
	}
	wg.Wait()
	acks = append(acks, joins...)
	for _, ack := range joins {
		if !ack.Accepted {
			return acks, fmt.Errorf("%w: %s", engine.ErrDispatchPending, ack.Error)
		}
	}
	return acks, nil
}

//nolint:gocritic // Follow the policy interface's value semantics.
func scaleUpProgress(obs engine.Observation, reconfig engine.Reconfig) engine.Progress {
	members, found := membersOf(obs), ranksOf(obs)
	pending, waiting, done := false, false, 0
	for _, id := range reconfig.Participants {
		member, r := members[id], found[id]
		switch {
		case member != nil && member.Terminal:
			return failed(fmt.Sprintf("%s died during scale-up", id))
		case member == nil || member.Unknown || r == nil || !r.Reached:
			waiting = true
		case r.RequestID == reconfig.ID && r.FTState == "failed":
			return failed(fmt.Sprintf("%s failed scale-up: %s", id, r.FTError))
		case r.RequestID == reconfig.ID && r.FTState == "completed" && member.Serving:
			done++
		case r.RequestID == reconfig.ID && r.FTState == "recovering":
		case r.Status == "unhealthy" || r.Status == "diagnosing":
			return failed(fmt.Sprintf("%s faulted during scale-up", id))
		case r.FTState == "recovering":
			return failed(fmt.Sprintf("%s runs another recovery request", id))
		case r.RequestID != reconfig.ID && member.Serving:
			pending = true
		default:
			waiting = true
		}
	}
	for _, id := range reconfig.Add {
		member, r := members[id], found[id]
		switch {
		case member != nil && member.Terminal:
			return failed(fmt.Sprintf("%s died during launch", id))
		case member == nil || r == nil:
			waiting = true
		case r.launcher.State == "dead" && r.LaunchID == reconfig.ID:
			return failed(fmt.Sprintf("%s launcher process exited during scale-up", id))
		case r.LaunchID == reconfig.ID && member.Serving:
			done++
		case r.LaunchID == reconfig.ID:
		case r.LaunchID != "":
			return failed(fmt.Sprintf("%s belongs to a different launch", id))
		case member.Joinable && r.Standby:
			pending = true
		default:
			waiting = true
		}
	}
	want := len(reconfig.Participants) + len(reconfig.Add)
	switch {
	case done == want:
		return engine.Progress{State: engine.Succeeded, Reason: "all restored ranks serving"}
	case pending && !waiting:
		return engine.Progress{State: engine.DispatchPending, Reason: "dispatch remaining scale-up members"}
	}
	return engine.Progress{State: engine.Running, Reason: fmt.Sprintf("%d of %d restored ranks serving", done, want)}
}
