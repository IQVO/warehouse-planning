package memory_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/repocontract"
	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/domain/labourplan"
)

func TestShiftProjectionStore_SatisfiesTheRepositoryContract(t *testing.T) {
	repocontract.RunShiftProjections(t, func(*testing.T) ports.ShiftProjectionStore { return memory.NewShiftProjectionStore() })
}

func TestLabourPlanRepo_CoveringPlan(t *testing.T) {
	ctx, repo := context.Background(), memory.NewLabourPlanRepo()
	start := time.Date(2026, 12, 26, 6, 0, 0, 0, time.UTC)
	for _, s := range []struct {
		shift string
		start time.Time
	}{{"a", start}, {"b", start}, {"late", start.Add(2 * time.Hour)}} {
		p, _, err := labourplan.New(labourplan.Spec{SiteID: "S1", ShiftID: s.shift, PathID: "PICK", RateUnitsPerHour: 1, Hours: 8,
			ShiftStart: &s.start, HeadsSource: labourplan.HeadsFromRequest}, start)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.Save(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	for name, tc := range map[string]struct {
		at   time.Time
		want string
	}{
		"before":                      {start.Add(-time.Second), ""},
		"start is inclusive, id ties": {start, "b"},
		"latest start wins":           {start.Add(3 * time.Hour), "late"},
		"end is exclusive":            {start.Add(10 * time.Hour), ""},
	} {
		p, found, err := repo.CoveringPlan(ctx, "S1", "PICK", tc.at)
		if err != nil || found != (tc.want != "") || (found && p.Spec().ShiftID != tc.want) {
			t.Errorf("%s: %v %v %v", name, p, found, err)
		}
	}
}
