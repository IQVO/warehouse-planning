package repocontract

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

var shiftAt = time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

const shiftPath = "PICK"

// RunShiftProjections is the behaviour every ports.ShiftProjectionStore has.
// newStore returns an empty store.
func RunShiftProjections(t *testing.T, newStore func(t *testing.T) ports.ShiftProjectionStore) {
	t.Run("backlog replaces only a greater version", func(t *testing.T) { backlogVersions(t, newStore(t)) })
	t.Run("headcount history appends, prunes and refuses older", func(t *testing.T) { headcountHistory(t, newStore(t)) })
	t.Run("state round trips per path", func(t *testing.T) { projectionState(t, newStore(t)) })
}

func backlogVersions(t *testing.T, s ports.ShiftProjectionStore) {
	t.Helper()
	ctx := context.Background()
	b := shiftprojection.Backlog{
		SiteID: "S1", SourcePathID: "pick", ObservedAt: shiftAt, Version: 2, Window: 30 * time.Minute, CompletedUnits: 3,
		Buckets: []shiftprojection.Bucket{{CutoffAt: shiftAt.Add(time.Hour), PendingUnits: 4, ReleasedUnits: 1}},
	}
	older, same, newer := b, b, b
	older.Version, same.CompletedUnits, newer.Version, newer.Buckets = 1, 99, 3, nil
	for i, tc := range []struct {
		in   shiftprojection.Backlog
		want bool
	}{{b, true}, {older, false}, {same, false}} {
		if got, err := s.SaveBacklog(ctx, tc.in); err != nil || got != tc.want {
			t.Fatalf("save %d: %v %v", i, got, err)
		}
	}
	key := shiftprojection.Key{SiteID: "S1", PathID: shiftPath}
	in, err := s.Inputs(ctx, key)
	if err != nil || !reflect.DeepEqual(in.Backlogs, []shiftprojection.Backlog{b}) || !in.SiteBacklogSeenAt.Equal(shiftAt) {
		t.Fatalf("inputs = %+v %v", in, err)
	}
	if got, err := s.SaveBacklog(ctx, newer); err != nil || !got {
		t.Fatalf("newer: %v %v", got, err)
	}
	if in, err = s.Inputs(ctx, key); err != nil || len(in.Backlogs) != 1 || len(in.Backlogs[0].Buckets) != 0 {
		t.Fatalf("after newer: %+v %v", in, err)
	}
}

func headcountHistory(t *testing.T, s ports.ShiftProjectionStore) {
	t.Helper()
	ctx := context.Background()
	sample := func(path string, version int64, at time.Time) shiftprojection.Headcount {
		return shiftprojection.Headcount{SiteID: "S1", PathID: path, WorkingHeads: int(version), OnBreakHeads: 1, ObservedAt: at, Version: version}
	}
	old := sample(shiftPath, 1, shiftAt.Add(-shiftprojection.HeadcountRetention-time.Second))
	edge := sample(shiftPath, 2, shiftAt.Add(-shiftprojection.HeadcountRetention))
	latest := sample(shiftPath, 4, shiftAt)
	for i, tc := range []struct {
		in   shiftprojection.Headcount
		want bool
	}{{old, true}, {edge, true}, {latest, true}, {sample(shiftPath, 4, shiftAt), false}, {sample(shiftPath, 3, shiftAt), false}, {sample("PACK", 1, shiftAt.Add(time.Minute)), true}} {
		if got, err := s.SaveHeadcount(ctx, tc.in); err != nil || got != tc.want {
			t.Fatalf("save %d: %v %v", i, got, err)
		}
	}
	in, err := s.Inputs(ctx, shiftprojection.Key{SiteID: "S1", PathID: shiftPath})
	if err != nil || !reflect.DeepEqual(in.Headcounts, []shiftprojection.Headcount{edge, latest}) || !in.SiteHeadcountSeenAt.Equal(shiftAt.Add(time.Minute)) {
		t.Fatalf("inputs = %+v %v", in, err)
	}
	keys, err := s.Keys(ctx)
	if err != nil || !reflect.DeepEqual(keys, []shiftprojection.Key{{SiteID: "S1", PathID: "PACK"}, {SiteID: "S1", PathID: shiftPath}}) {
		t.Fatalf("keys = %+v %v", keys, err)
	}
}

func projectionState(t *testing.T, s ports.ShiftProjectionStore) {
	t.Helper()
	ctx := context.Background()
	key := shiftprojection.Key{SiteID: "S1", PathID: shiftPath}
	state, claimed, err := s.Claim(ctx, key)
	if err != nil || !claimed || state.Projection != nil || state.Published != nil || len(state.Latches) != 0 {
		t.Fatalf("first claim = %+v %v %v", state, claimed, err)
	}
	if got, err := s.Projections(ctx, "S1"); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("before any evaluation = %#v %v", got, err)
	}
	heads := 2
	p := shiftprojection.Projection{SiteID: "S1", PathID: shiftPath, State: shiftprojection.StateAtRisk, WorkingHeads: &heads, BacklogUnits: 5, EvaluatedAt: shiftAt, Version: 1}
	want := shiftprojection.PathState{Projection: &p, Published: &p, Latches: []shiftprojection.Latch{{CutoffAt: shiftAt, ClearPasses: 1}}}
	if err := s.SaveState(ctx, key, want); err != nil {
		t.Fatal(err)
	}
	state, _, err = s.Claim(ctx, key)
	if err != nil || !reflect.DeepEqual(state, want) {
		t.Fatalf("claim = %+v %v", state, err)
	}
	assertProjections(t, s, p)
}

// assertProjections: the site lists exactly p, another site nothing.
func assertProjections(t *testing.T, s ports.ShiftProjectionStore, p shiftprojection.Projection) {
	t.Helper()
	ctx := context.Background()
	got, err := s.Projections(ctx, "S1")
	if err != nil || !reflect.DeepEqual(got, []shiftprojection.Projection{p}) {
		t.Fatalf("projections = %+v %v", got, err)
	}
	if other, err := s.Projections(ctx, "S2"); err != nil || len(other) != 0 {
		t.Fatalf("other site = %+v %v", other, err)
	}
}
