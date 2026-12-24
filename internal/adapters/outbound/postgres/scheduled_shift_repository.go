package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

// ScheduledShiftRepo is a pgxpool-backed ports.ScheduledShiftRepository over
// the scheduled_shifts table (migration 0020): the local copy of
// workforce-scheduling's shifts, one row per scheduled shift id (docs/adr/0029).
// Inside a ports.UnitOfWork it uses the transaction carried by ctx, so the
// consumer's processed-event claim and the Record commit or roll back together.
type ScheduledShiftRepo struct {
	pool *pgxpool.Pool
}

// NewScheduledShiftRepo constructs a ScheduledShiftRepo over pool.
func NewScheduledShiftRepo(pool *pgxpool.Pool) *ScheduledShiftRepo {
	return &ScheduledShiftRepo{pool: pool}
}

// Record implements ports.ScheduledShiftRepository: an UPSERT whose WHERE is
// the version guard (a stored row is replaced only by a HIGHER version). No row
// returned means the guard refused it (Stale); a returned row says whether it
// was inserted (xmax = 0: nothing was there, so a cancel is a tombstone) or
// replaced a lower version.
func (r *ScheduledShiftRepo) Record(ctx context.Context, s scheduledshift.Shift) (scheduledshift.Outcome, error) {
	start, end, hasWindow := s.Window()
	var from, to *time.Time
	if hasWindow {
		from, to = &start, &end
	}
	var inserted bool
	err := queryFor(ctx, r.pool).QueryRow(ctx, `
		INSERT INTO scheduled_shifts (scheduled_shift_id, site, shift_date, shift_code, starts_at, ends_at,
		                              cancelled, reason_code, version, as_of)
		VALUES ($1, $2, $3::date, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (scheduled_shift_id) DO UPDATE
		   SET site = EXCLUDED.site, shift_date = EXCLUDED.shift_date, shift_code = EXCLUDED.shift_code,
		       starts_at = EXCLUDED.starts_at, ends_at = EXCLUDED.ends_at, cancelled = EXCLUDED.cancelled,
		       reason_code = EXCLUDED.reason_code, version = EXCLUDED.version, as_of = EXCLUDED.as_of
		 WHERE scheduled_shifts.version < EXCLUDED.version
		RETURNING (xmax = 0)
	`, s.ID(), s.Site(), s.ShiftDate(), s.Code(), from, to, s.Cancelled(), s.ReasonCode(), s.Version(), s.AsOf()).Scan(&inserted)
	if errors.Is(err, pgx.ErrNoRows) {
		return scheduledshift.Stale, nil
	}
	if err != nil {
		return "", err
	}
	if inserted {
		return s.OutcomeAgainst(0, false), nil
	}
	return scheduledshift.Applied, nil
}

// Get implements ports.ScheduledShiftRepository.
func (r *ScheduledShiftRepo) Get(ctx context.Context, id string) (*scheduledshift.Shift, bool, error) {
	var (
		p    scheduledshift.Params
		date time.Time
		from *time.Time
		to   *time.Time
	)
	err := queryFor(ctx, r.pool).QueryRow(ctx, `
		SELECT scheduled_shift_id, site, shift_date, shift_code, starts_at, ends_at, cancelled, reason_code, version, as_of
		FROM scheduled_shifts WHERE scheduled_shift_id = $1`, id).
		Scan(&p.ID, &p.Site, &date, &p.Code, &from, &to, &p.Cancelled, &p.ReasonCode, &p.Version, &p.AsOf)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	p.ShiftDate = date.Format(time.DateOnly)
	if from != nil {
		p.StartsAt = *from
	}
	if to != nil {
		p.EndsAt = *to
	}
	s, err := scheduledshift.New(p)
	if err != nil {
		return nil, false, fmt.Errorf("scheduled_shifts row %s: %w", id, err)
	}
	return &s, true, nil
}
