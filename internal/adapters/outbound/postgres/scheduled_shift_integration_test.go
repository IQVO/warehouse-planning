//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/repocontract"
	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

var _ ports.ScheduledShiftRepository = (*postgres.ScheduledShiftRepo)(nil)

// The Postgres copy shows the behaviour the in-memory double shows
// (memory/scheduled_shift_repository_test.go runs the same suite): the version
// guard lives in the UPSERT's WHERE, a cancel that arrives first is a
// tombstone and the window comes back as the same instants. One database
// serves the suite; every case starts from an empty table.
func TestScheduledShiftRepo_SatisfiesTheRepositoryContract(t *testing.T) {
	pool := newMigratedPool(t)
	repocontract.RunScheduledShifts(t, func(t *testing.T) ports.ScheduledShiftRepository {
		t.Helper()
		if _, err := pool.Exec(context.Background(), `TRUNCATE scheduled_shifts`); err != nil {
			t.Fatal(err)
		}
		return postgres.NewScheduledShiftRepo(pool)
	})
}

func shiftAt(t *testing.T, version int64) scheduledshift.Shift {
	t.Helper()
	zone := time.FixedZone("-03", -3*3600)
	s, err := scheduledshift.New(scheduledshift.Params{
		ID: "single-unit", Site: "WH1", ShiftDate: "2026-12-21", Code: "NIGHT",
		StartsAt: time.Date(2026, 12, 21, 22, 0, 0, 0, zone), EndsAt: time.Date(2026, 12, 22, 6, 0, 0, 0, zone),
		Version: version, AsOf: lsFrom,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The claim (consumer scheduled-shift-consumer) and the record commit or roll
// back together, through the real use case; a stale version is claimed but
// changes nothing.
func TestScheduledShiftRepo_ClaimAndRecordCommitOrRollBackTogether(t *testing.T) {
	pool := newMigratedPool(t)
	uow := postgres.NewUnitOfWork(pool)
	repo := postgres.NewScheduledShiftRepo(pool)
	processed := postgres.NewProcessedEventRepo(pool)
	ctx := context.Background()
	boom := errors.New("injected failure after the write")

	err := uow.Do(ctx, func(ctx context.Context) error {
		if claimed, err := processed.Claim(ctx, "scheduled-shift-consumer", "evt-1"); err != nil || !claimed {
			return fmt.Errorf("claim = %v: %w", claimed, err)
		}
		if _, err := repo.Record(ctx, shiftAt(t, 1)); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	count := func(q string) int {
		var n int
		if err := pool.QueryRow(ctx, q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if count("SELECT count(*) FROM scheduled_shifts") != 0 || count("SELECT count(*) FROM processed_events WHERE consumer='scheduled-shift-consumer'") != 0 {
		t.Fatal("a failed unit of work left a shift or a claim behind")
	}
	record := &usecases.RecordScheduledShift{UoW: uow, ProcessedEvents: processed, Shifts: repo}
	for i, step := range []struct {
		event   string
		version int64
		want    string
	}{
		{"evt-1", 1, ports.ScheduledShiftApplied},
		{"evt-1", 1, ports.ScheduledShiftDuplicate},
		{"evt-2", 1, ports.ScheduledShiftStale},
		{"evt-3", 2, ports.ScheduledShiftApplied},
	} {
		outcome, err := record.Handle(ctx, "scheduled-shift-consumer", step.event, shiftAt(t, step.version))
		if err != nil || outcome != step.want {
			t.Fatalf("delivery %d = %s, %v; want %s", i+1, outcome, err, step.want)
		}
	}
	if count("SELECT count(*) FROM scheduled_shifts WHERE version = 2") != 1 || count("SELECT count(*) FROM processed_events WHERE consumer='scheduled-shift-consumer'") != 3 {
		t.Fatal("the copy must hold one row per shift id at the highest version and one claim per event id")
	}
}

// Two writers racing for the same shift end on the highest version, whatever
// the order the transactions commit in.
func TestScheduledShiftRepo_ConcurrentRecordsEndOnTheHighestVersion(t *testing.T) {
	pool := newMigratedPool(t)
	repo := postgres.NewScheduledShiftRepo(pool)
	ctx := context.Background()
	const versions = 12
	errs := make(chan error, versions)
	for v := int64(1); v <= versions; v++ {
		go func() {
			_, err := repo.Record(ctx, shiftAt(t, v))
			errs <- err
		}()
	}
	for range versions {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	got, found, err := repo.Get(ctx, "single-unit")
	if err != nil || !found || got.Version() != versions {
		t.Fatalf("stored = %+v %v %v, want version %d", got, found, err, versions)
	}
}

// The table refuses what the domain refuses, keeps its keys byte for byte, and
// migration 0020 is reversible.
func TestMigration0020_ChecksCollationAndDownUp(t *testing.T) {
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
	const cols = `(scheduled_shift_id, site, shift_date, shift_code, starts_at, ends_at, cancelled, version, as_of)`
	for name, q := range map[string]string{
		"blank id":                  `INSERT INTO scheduled_shifts ` + cols + ` VALUES ('', 'WH1', '2026-12-21', 'N', now(), now() + interval '8 hours', false, 1, now())`,
		"blank site":                `INSERT INTO scheduled_shifts ` + cols + ` VALUES ('x', '', '2026-12-21', 'N', now(), now() + interval '8 hours', false, 1, now())`,
		"blank code":                `INSERT INTO scheduled_shifts ` + cols + ` VALUES ('x', 'WH1', '2026-12-21', '', now(), now() + interval '8 hours', false, 1, now())`,
		"version zero":              `INSERT INTO scheduled_shifts ` + cols + ` VALUES ('x', 'WH1', '2026-12-21', 'N', now(), now() + interval '8 hours', false, 0, now())`,
		"scheduled without a start": `INSERT INTO scheduled_shifts ` + cols + ` VALUES ('x', 'WH1', '2026-12-21', 'N', NULL, now() + interval '8 hours', false, 1, now())`,
		"scheduled without an end":  `INSERT INTO scheduled_shifts ` + cols + ` VALUES ('x', 'WH1', '2026-12-21', 'N', now(), NULL, false, 1, now())`,
		"end not after start":       `INSERT INTO scheduled_shifts ` + cols + ` VALUES ('x', 'WH1', '2026-12-21', 'N', now(), now(), false, 1, now())`,
		"cancelled with a window":   `INSERT INTO scheduled_shifts ` + cols + ` VALUES ('x', 'WH1', '2026-12-21', 'N', now(), now() + interval '8 hours', true, 1, now())`,
		"missing as_of":             `INSERT INTO scheduled_shifts (scheduled_shift_id, site, shift_date, shift_code, cancelled, version) VALUES ('x', 'WH1', '2026-12-21', 'N', true, 1)`,
	} {
		if _, err := pool.Exec(ctx, q); err == nil {
			t.Errorf("%s: the table accepted a row the domain refuses", name)
		}
	}
	// COLLATE "C": ids differing by case are different keys (and so are two
	// ids a case-insensitive collation would equate).
	for _, id := range []string{"abc", "ABC"} {
		if _, err := pool.Exec(ctx, `INSERT INTO scheduled_shifts `+cols+` VALUES ($1, 'WH1', '2026-12-21', 'N', NULL, NULL, true, 2, now())`, id); err != nil {
			t.Fatalf("insert %q: %v", id, err)
		}
	}
	assertCollatedC(t, pool, "scheduled_shifts", "scheduled_shift_id", "site", "shift_code", "reason_code")
	m, err := migrate.New("file://"+migrationsDir(t), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = m.Close() }()
	if err := m.Migrate(19); err != nil {
		t.Fatalf("down 0020: %v", err)
	}
	var tables int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'scheduled_shifts'").Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("scheduled_shifts survived the down migration: %d, %v", tables, err)
	}
	if err := m.Up(); err != nil {
		t.Fatalf("up again: %v", err)
	}
}

// assertCollatedC fails for every named text column of the table that is not
// COLLATE "C": opaque ids, sites and codes are compared byte for byte, so a
// column left on the database default would equate ids a "C" column keeps apart.
func assertCollatedC(t *testing.T, pool *pgxpool.Pool, table string, columns ...string) {
	t.Helper()
	for _, column := range columns {
		var collation *string
		err := pool.QueryRow(context.Background(), `SELECT collation_name FROM information_schema.columns WHERE table_name = $1 AND column_name = $2`, table, column).Scan(&collation)
		if err != nil || collation == nil || *collation != "C" {
			t.Errorf("%s.%s collation = %v, %v; want C", table, column, collation, err)
		}
	}
}
