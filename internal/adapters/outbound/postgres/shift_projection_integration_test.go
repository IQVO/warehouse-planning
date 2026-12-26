//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/repocontract"
	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/domain/labourplan"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

func TestShiftProjectionStore_SatisfiesTheRepositoryContract(t *testing.T) {
	pool := newMigratedPool(t)
	repocontract.RunShiftProjections(t, func(t *testing.T) ports.ShiftProjectionStore {
		t.Helper()
		if _, err := pool.Exec(context.Background(),
			`TRUNCATE shift_backlog_snapshots, shift_headcount_samples, shift_projection_states`); err != nil {
			t.Fatal(err)
		}
		return postgres.NewShiftProjectionStore(pool)
	})
}

// A path claimed by one unit of work is skipped by another, not waited for.
func TestShiftProjectionStore_ClaimSkipsALockedPath(t *testing.T) {
	ctx := context.Background()
	pool := newMigratedPool(t)
	uow, store := postgres.NewUnitOfWork(pool), postgres.NewShiftProjectionStore(pool)
	key := shiftprojection.Key{SiteID: "S1", PathID: "PICK"}
	if _, _, err := store.Claim(ctx, key); err != nil {
		t.Fatal(err)
	}
	err := uow.Do(ctx, func(txCtx context.Context) error {
		if _, claimed, err := store.Claim(txCtx, key); err != nil || !claimed {
			t.Fatalf("holder: %v %v", claimed, err)
		}
		bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if _, claimed, err := store.Claim(bounded, key); err != nil || claimed {
			t.Fatalf("rival: claimed=%v err=%v", claimed, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestLabourPlanRepo_CoveringPlan(t *testing.T) {
	ctx := context.Background()
	repo := postgres.NewLabourPlanRepo(newMigratedPool(t))
	start := time.Date(2026, 12, 26, 6, 0, 0, 0, time.UTC)
	for _, shift := range []string{"a", "b"} {
		p, _, err := labourplan.New(labourplan.Spec{SiteID: "S1", ShiftID: shift, PathID: "PICK", RateUnitsPerHour: 1, Hours: 8,
			ShiftStart: &start, HeadsSource: labourplan.HeadsFromRequest}, start)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.Save(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	for at, want := range map[time.Time]string{start.Add(-time.Second): "", start: "b", start.Add(8 * time.Hour): ""} {
		p, found, err := repo.CoveringPlan(ctx, "S1", "PICK", at)
		if err != nil || found != (want != "") || (found && p.Spec().ShiftID != want) {
			t.Errorf("at %v: %v %v %v", at, p, found, err)
		}
	}
}
