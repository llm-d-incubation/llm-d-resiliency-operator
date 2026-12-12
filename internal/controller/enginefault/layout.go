// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginefault

import (
	"errors"
	"fmt"

	"github.com/llm-d/llm-d-resiliency-operator/internal/engine"
	"github.com/llm-d/llm-d-resiliency-operator/internal/workload"
)

func checkPodLayouts(next *Record, group *workload.Group, obs *engine.Observation) error {
	prior := next.VerifiedLayouts
	next.VerifiedLayouts = nil
	if obs.PodLayouts == nil {
		return nil
	}
	var blocked error
	next.VerifiedLayouts = make(map[string]string)
	for i := range group.Pods {
		pod := &group.Pods[i]
		if pod.State == workload.PodTerminating {
			continue
		}
		report := obs.PodLayouts[pod.UID]
		cached := errors.Is(report.Err, engine.ErrLayoutUnavailable) && prior[pod.UID] == report.Key
		if report.Key != "" && (report.Err == nil || cached) {
			next.VerifiedLayouts[pod.UID] = report.Key
			continue
		}
		if report.Err == nil {
			report.Err = errors.New("missing Pod inventory")
			obs.PodLayouts[pod.UID] = report
		}
		if pod.State != workload.PodStarting {
			blocked = errors.Join(blocked, fmt.Errorf("unverified layout for Pod %s (%s): %w", pod.Name, pod.UID, report.Err))
		}
	}
	return blocked
}

func (current *view) layoutError(next *Record, lists ...[]engine.MemberID) error {
	if current.obs.PodLayouts == nil {
		return nil
	}
	for _, ids := range lists {
		for _, id := range ids {
			m := current.members[id]
			if m == nil || isLost(next, current.group, id) || next.VerifiedLayouts[m.Pod.UID] != "" {
				continue
			}
			return fmt.Errorf("unverified layout for %s on Pod %s", id, m.Pod.Name)
		}
	}
	return nil
}

// An engine container can restart between the shrink and a saved Pod deletion.
func mayRemove(next *Record, obs *engine.Observation, pod *workload.Pod) bool {
	return obs.PodLayouts == nil || (next.VerifiedLayouts[pod.UID] != "" && next.Pods[pod.UID].Identity == pod.Identity)
}
