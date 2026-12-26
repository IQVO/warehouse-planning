package memory

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

// ShiftProjectionStore is the in-memory ports.ShiftProjectionStore. A TEST
// DOUBLE only (ADR 0016); Claim never refuses (the in-memory unit of work
// serializes).
type ShiftProjectionStore struct {
	mu       sync.Mutex
	backlogs map[sourceKey]shiftprojection.Backlog
	samples  map[shiftprojection.Key][]shiftprojection.Headcount
	states   map[shiftprojection.Key]shiftprojection.PathState
}

type sourceKey struct{ siteID, sourcePathID string }

// NewShiftProjectionStore constructs an empty store.
func NewShiftProjectionStore() *ShiftProjectionStore {
	return &ShiftProjectionStore{
		backlogs: map[sourceKey]shiftprojection.Backlog{},
		samples:  map[shiftprojection.Key][]shiftprojection.Headcount{},
		states:   map[shiftprojection.Key]shiftprojection.PathState{},
	}
}

// SaveBacklog implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) SaveBacklog(_ context.Context, b shiftprojection.Backlog) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := sourceKey{b.SiteID, b.SourcePathID}
	if stored, ok := s.backlogs[k]; ok && stored.Version >= b.Version {
		return false, nil
	}
	b.Buckets = slices.Clone(b.Buckets)
	s.backlogs[k] = b
	return true, nil
}

// SaveHeadcount implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) SaveHeadcount(_ context.Context, h shiftprojection.Headcount) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := h.Key()
	history := s.samples[k]
	if n := len(history); n > 0 && history[n-1].Version >= h.Version {
		return false, nil
	}
	keepFrom := h.ObservedAt.Add(-shiftprojection.HeadcountRetention)
	history = slices.DeleteFunc(slices.Clone(history), func(old shiftprojection.Headcount) bool {
		return old.ObservedAt.Before(keepFrom)
	})
	s.samples[k] = append(history, h)
	return true, nil
}

// Keys implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) Keys(context.Context) ([]shiftprojection.Key, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[shiftprojection.Key]bool{}
	for _, b := range s.backlogs {
		seen[b.Key()] = true
	}
	for k := range s.samples {
		seen[k] = true
	}
	return slices.SortedFunc(maps.Keys(seen), func(a, b shiftprojection.Key) int {
		return cmp.Or(cmp.Compare(a.SiteID, b.SiteID), cmp.Compare(a.PathID, b.PathID))
	}), nil
}

// Claim implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) Claim(_ context.Context, key shiftprojection.Key) (shiftprojection.PathState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.states[key], true, nil
}

// Inputs implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) Inputs(_ context.Context, key shiftprojection.Key) (shiftprojection.Inputs, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	in := shiftprojection.Inputs{Headcounts: slices.Clone(s.samples[key])}
	for _, b := range s.backlogs {
		if b.SiteID != key.SiteID {
			continue
		}
		in.SiteBacklogSeenAt = latest(in.SiteBacklogSeenAt, b.ObservedAt)
		if b.Key() == key {
			in.Backlogs = append(in.Backlogs, b)
		}
	}
	for k, history := range s.samples {
		if k.SiteID == key.SiteID {
			in.SiteHeadcountSeenAt = latest(in.SiteHeadcountSeenAt, history[len(history)-1].ObservedAt)
		}
	}
	return in, nil
}

func latest(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// SaveState implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) SaveState(_ context.Context, key shiftprojection.Key, state shiftprojection.PathState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.states[key] = state
	return nil
}

// Projections implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) Projections(_ context.Context, siteID string) ([]shiftprojection.Projection, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]shiftprojection.Projection, 0)
	for k, state := range s.states {
		if k.SiteID == siteID && state.Projection != nil {
			out = append(out, *state.Projection)
		}
	}
	slices.SortFunc(out, func(a, b shiftprojection.Projection) int { return cmp.Compare(a.PathID, b.PathID) })
	return out, nil
}

// Snapshot implements Snapshotter.
func (s *ShiftProjectionStore) Snapshot() func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	backlogs, samples, states := maps.Clone(s.backlogs), maps.Clone(s.samples), maps.Clone(s.states)
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.backlogs, s.samples, s.states = backlogs, samples, states
	}
}
