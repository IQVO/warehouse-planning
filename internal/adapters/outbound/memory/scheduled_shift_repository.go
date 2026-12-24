package memory

import (
	"context"
	"sync"

	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

// ScheduledShiftRepo is an in-memory, mutex-guarded
// ports.ScheduledShiftRepository: one shift per scheduled shift id, replaced
// only by a higher version. A TEST DOUBLE only (ADR 0016).
type ScheduledShiftRepo struct {
	mu    sync.Mutex
	store map[string]scheduledshift.Shift
}

// NewScheduledShiftRepo constructs an empty ScheduledShiftRepo.
func NewScheduledShiftRepo() *ScheduledShiftRepo {
	return &ScheduledShiftRepo{store: make(map[string]scheduledshift.Shift)}
}

// Record implements ports.ScheduledShiftRepository with the rule
// (Shift.OutcomeAgainst) the Postgres adapter applies in SQL.
func (r *ScheduledShiftRepo) Record(_ context.Context, s scheduledshift.Shift) (scheduledshift.Outcome, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, found := r.store[s.ID()]
	outcome := s.OutcomeAgainst(cur.Version(), found)
	if outcome != scheduledshift.Stale {
		r.store[s.ID()] = s
	}
	return outcome, nil
}

// Get implements ports.ScheduledShiftRepository.
func (r *ScheduledShiftRepo) Get(_ context.Context, id string) (*scheduledshift.Shift, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.store[id]
	if !ok {
		return nil, false, nil
	}
	return &s, true, nil
}

// Len is the number of stored shifts, tombstones included -- a test inspection
// helper.
func (r *ScheduledShiftRepo) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.store)
}

// Snapshot implements Snapshotter.
func (r *ScheduledShiftRepo) Snapshot() func() {
	r.mu.Lock()
	defer r.mu.Unlock()
	saved := make(map[string]scheduledshift.Shift, len(r.store))
	for k, v := range r.store {
		saved[k] = v
	}
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.store = saved
	}
}
