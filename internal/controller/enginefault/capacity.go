// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginefault

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/llm-d/llm-d-resiliency-operator/internal/workload"
)

func (fsm *controller) restore(ctx context.Context, next *Record, current *view, now time.Time) error {
	mode := fsm.config.CapacityRestore
	if mode == RestoreResetAll {
		if next.Incident != nil && next.Incident.TargetMembers > len(current.admitted) {
			return fsm.resetAll(ctx, next, ResetCapacity, "restoring capacity", now)
		}
		for _, state := range next.Members {
			if state == Excluded || state == Rejected {
				return fsm.resetAll(ctx, next, ResetCapacity, "restoring capacity", now)
			}
		}
		return nil
	}
	if mode == RestoreResetPod && next.Incident != nil && next.Incident.TargetMembers > 0 {
		for _, pod := range current.group.Pods {
			if hasState(next, pod.Identity, Admitted) && hasState(next, pod.Identity, Excluded) {
				fsm.closeIncident(next, Shrunk, now)
				break
			}
		}
	}
	var targets []workload.PodRef
	for _, uid := range slices.Sorted(maps.Keys(next.Pods)) {
		saved := next.Pods[uid]
		if saved.Removing || !onlyExcluded(next, saved.Identity) {
			continue
		}
		pod := find(current.group, uid)
		if pod == nil {
			forget(next, uid)
			continue
		}
		if !mayRemove(next, &current.obs, pod) {
			continue
		}
		saved.Removing = true
		next.Pods[uid] = saved
		targets = append(targets, podRef(uid, &saved))
	}
	switch {
	case len(targets) == 0:
		return nil
	case mode == RestoreResetPod && !fsm.canReplace(next):
		for _, pod := range targets {
			keep(next, pod.UID)
		}
		return nil
	}
	if err := fsm.save(ctx, next); err != nil {
		return err
	}
	fsm.remove(ctx, next, targets, true)
	return nil
}

func (fsm *controller) canReplace(next *Record) bool {
	capabilities := fsm.eng.Capabilities()
	return capabilities.Grow && (capabilities.RestoreSize == 0 ||
		(next.Incident != nil && next.Incident.TargetMembers == capabilities.RestoreSize))
}

func (fsm *controller) remove(ctx context.Context, next *Record, pods []workload.PodRef, record bool) {
	release := fsm.config.CapacityRestore == RestoreRelease
	if fsm.would(fmt.Sprintf("%s %v", fsm.config.CapacityRestore, pods)) {
		return
	}
	var err error
	if release {
		err = fsm.wl.Release(ctx, pods)
	} else {
		err = fsm.wl.Reset(ctx, pods)
	}
	unsupported := errors.Is(err, workload.ErrUnsupported)
	needsAll := next.Incident != nil && next.Incident.TargetMembers > 0
	split := unsupported && len(pods) > 1 && !needsAll
	switch {
	case record && !split && release:
		fsm.recorder.ReleaseRequested(pods, err)
	case record && !split:
		fsm.recorder.PodResetRequested(pods, err)
	}
	switch {
	case split:
		for _, pod := range pods {
			fsm.remove(ctx, next, []workload.PodRef{pod}, record)
		}
	case unsupported:
		for _, ref := range pods {
			keep(next, ref.UID)
		}
		if next.Incident != nil && next.Incident.TargetMembers > 0 {
			fsm.closeIncident(next, Shrunk, fsm.now().UTC())
		}
	default:
		fsm.called(err)
	}
}

// keep leaves a Pod as it is: its members stay out until the next group.
func keep(next *Record, uid string) {
	saved := next.Pods[uid]
	saved.Removing = false
	next.Pods[uid] = saved
	for id, state := range next.Members {
		if identityOf(id) == saved.Identity && state == Excluded {
			next.Members[id] = Rejected
		}
	}
}

func onlyExcluded(next *Record, identity string) bool {
	found := false
	for id, state := range next.Members {
		if identityOf(id) == identity {
			if state != Excluded {
				return false
			}
			found = true
		}
	}
	return found
}

func hasState(next *Record, identity string, state MemberState) bool {
	for id, memberState := range next.Members {
		if memberState == state && identityOf(id) == identity {
			return true
		}
	}
	return false
}
