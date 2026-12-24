//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/warehouse-planning/internal/domain/labourplan"
)

// A real upgrade over existing rows, then down and up again (docs/adr/0029):
// a plan stored before migration 0021 reads back naming no scheduled shift and
// with no window source, the columns refuse a half-set pair, and the down
// migration forgets the shift but keeps the window.
func TestMigration0021_UpgradeKeepsStoredPlansAndTheChecksHold(t *testing.T) {
	databaseURL := startPostgres(t)
	if err := postgres.RunMigrations(databaseURL, migrationsDir(t)); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.NewPool(context.Background(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx := context.Background()
	m, err := migrate.New("file://"+migrationsDir(t), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = m.Close() }()

	if err := m.Migrate(20); err != nil {
		t.Fatalf("down to 0020: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO labour_plans (site_id, shift_id, path_id, planned_heads, rate_units_per_hour, hours, installed_stations, shift_start, heads_source, version)
		VALUES ('SIM1', 'S1', 'PICK', 7, 10, 8, 12, '2026-12-22T01:00:00Z', 'request', 4)`); err != nil {
		t.Fatalf("a plan stored before the migration: %v", err)
	}
	if err := m.Up(); err != nil {
		t.Fatalf("up to 0021: %v", err)
	}
	repo := postgres.NewLabourPlanRepo(pool)
	plan, found, err := repo.Get(ctx, "SIM1", "S1", "PICK")
	if err != nil || !found {
		t.Fatalf("stored plan after the upgrade: %v %v", found, err)
	}
	if s := plan.Spec(); s.ScheduledShiftID != "" || s.WindowSource != "" || plan.Version() != 4 || s.Hours != 8 {
		t.Fatalf("plan = %+v v%d, want the legacy plan untouched", s, plan.Version())
	}

	assertWindowChecksHold(t, pool)
	assertCollatedC(t, pool, "labour_plans", "scheduled_shift_id")

	nameTheShift(t, plan)
	if err := repo.Save(ctx, plan); err != nil {
		t.Fatal(err)
	}
	assertDownKeepsTheWindow(t, pool, m)
}

// The columns refuse a half-set pair, an unknown source and a blank id, whatever
// the writer.
func assertWindowChecksHold(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	const cols = `(site_id, shift_id, path_id, planned_heads, rate_units_per_hour, hours, installed_stations, heads_source, version, scheduled_shift_id, window_source)`
	for name, q := range map[string]string{
		"a shift without a source":   `INSERT INTO labour_plans ` + cols + ` VALUES ('SIM1', 'S2', 'PICK', 1, 10, 8, 2, 'request', 1, 'x', NULL)`,
		"a source without a shift":   `INSERT INTO labour_plans ` + cols + ` VALUES ('SIM1', 'S2', 'PICK', 1, 10, 8, 2, 'request', 1, NULL, 'caller')`,
		"an unknown source":          `INSERT INTO labour_plans ` + cols + ` VALUES ('SIM1', 'S2', 'PICK', 1, 10, 8, 2, 'request', 1, 'x', 'event-time')`,
		"a blank scheduled shift id": `INSERT INTO labour_plans ` + cols + ` VALUES ('SIM1', 'S2', 'PICK', 1, 10, 8, 2, 'request', 1, '', 'caller')`,
	} {
		if _, err := pool.Exec(ctx, q); err == nil {
			t.Errorf("%s: the table accepted a row the domain refuses", name)
		}
	}
}

// The down migration forgets the shift and keeps the window; up again works.
func assertDownKeepsTheWindow(t *testing.T, pool *pgxpool.Pool, m *migrate.Migrate) {
	t.Helper()
	ctx := context.Background()
	if err := m.Migrate(20); err != nil {
		t.Fatalf("down 0021: %v", err)
	}
	var hours float64
	if err := pool.QueryRow(ctx, `SELECT hours FROM labour_plans WHERE site_id = 'SIM1'`).Scan(&hours); err != nil || hours != 8 {
		t.Fatalf("after the down migration hours = %v, %v; the window stays", hours, err)
	}
	if err := m.Up(); err != nil {
		t.Fatalf("up again: %v", err)
	}
}

// nameTheShift revises the plan to name a scheduled shift.
func nameTheShift(t *testing.T, plan *labourplan.Plan) {
	t.Helper()
	spec := plan.Spec()
	spec.ScheduledShiftID, spec.WindowSource = "0194f3c2-7b1a-7c3e-8a5d-1234567890ab", labourplan.WindowFromScheduledShift
	if revised, _, err := plan.Revise(spec, spec.ShiftStart.UTC()); err != nil || revised.ScheduledShiftID == "" {
		t.Fatalf("revise: %v %+v", err, revised)
	}
}
