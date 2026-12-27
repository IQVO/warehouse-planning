package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

// ShiftProjectionStore is the pgx-backed ports.ShiftProjectionStore over the
// tables of migration 0022. Inside a ports.UnitOfWork it uses the transaction
// carried by ctx, so a Claim's row lock lasts until that unit ends.
type ShiftProjectionStore struct {
	pool *pgxpool.Pool
}

// NewShiftProjectionStore constructs a ShiftProjectionStore over pool.
func NewShiftProjectionStore(pool *pgxpool.Pool) *ShiftProjectionStore {
	return &ShiftProjectionStore{pool: pool}
}

// SaveBacklog implements ports.ShiftProjectionStore; the version guard is in
// the upsert's WHERE.
func (s *ShiftProjectionStore) SaveBacklog(ctx context.Context, b shiftprojection.Backlog) (bool, error) {
	buckets, err := json.Marshal(b.Buckets)
	if err != nil {
		return false, err
	}
	tag, err := queryFor(ctx, s.pool).Exec(ctx, `
		INSERT INTO shift_backlog_snapshots AS stored
			(site_id, source_path_id, path_id, observed_at, version, window_nanos, completed_units, buckets)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (site_id, source_path_id) DO UPDATE SET
			observed_at = EXCLUDED.observed_at, version = EXCLUDED.version, window_nanos = EXCLUDED.window_nanos,
			completed_units = EXCLUDED.completed_units, buckets = EXCLUDED.buckets
		WHERE stored.version < EXCLUDED.version`,
		b.SiteID, b.SourcePathID, b.Key().PathID, b.ObservedAt, b.Version, int64(b.Window), b.CompletedUnits, buckets)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// SaveHeadcount implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) SaveHeadcount(ctx context.Context, h shiftprojection.Headcount) (bool, error) {
	q, key := queryFor(ctx, s.pool), h.Key()
	tag, err := q.Exec(ctx, `
		INSERT INTO shift_headcount_samples (site_id, path_id, version, observed_at, working_heads, on_break_heads)
		SELECT $1::text, $2::text, $3::bigint, $4::timestamptz, $5::bigint, $6::bigint
		WHERE NOT EXISTS (SELECT 1 FROM shift_headcount_samples WHERE site_id = $1 AND path_id = $2 AND version >= $3)
		ON CONFLICT (site_id, path_id, version) DO NOTHING`,
		key.SiteID, key.PathID, h.Version, h.ObservedAt, h.WorkingHeads, h.OnBreakHeads)
	if err != nil || tag.RowsAffected() == 0 {
		return false, err
	}
	_, err = q.Exec(ctx, `DELETE FROM shift_headcount_samples WHERE site_id = $1 AND path_id = $2 AND observed_at < $3`,
		key.SiteID, key.PathID, h.ObservedAt.Add(-shiftprojection.HeadcountRetention))
	return err == nil, err
}

// Keys implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) Keys(ctx context.Context) ([]shiftprojection.Key, error) {
	rows, err := queryFor(ctx, s.pool).Query(ctx, `
		SELECT site_id, path_id FROM shift_backlog_snapshots
		UNION SELECT site_id, path_id FROM shift_headcount_samples
		ORDER BY site_id, path_id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[shiftprojection.Key])
}

// Claim implements ports.ShiftProjectionStore: the row is created if missing,
// then locked, skipping one another instance holds.
func (s *ShiftProjectionStore) Claim(ctx context.Context, key shiftprojection.Key) (shiftprojection.PathState, bool, error) {
	var state shiftprojection.PathState
	q := queryFor(ctx, s.pool)
	if _, err := q.Exec(ctx, `INSERT INTO shift_projection_states (site_id, path_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		key.SiteID, key.PathID); err != nil {
		return state, false, err
	}
	var projection, published, latches []byte
	err := q.QueryRow(ctx, `
		SELECT projection, published, latches FROM shift_projection_states
		WHERE site_id = $1 AND path_id = $2 FOR UPDATE SKIP LOCKED`, key.SiteID, key.PathID).
		Scan(&projection, &published, &latches)
	if errors.Is(err, pgx.ErrNoRows) {
		return state, false, nil
	}
	if err != nil {
		return state, false, err
	}
	err = errors.Join(unmarshalIfSet(projection, &state.Projection), unmarshalIfSet(published, &state.Published),
		unmarshalIfSet(latches, &state.Latches))
	return state, err == nil, err
}

func unmarshalIfSet(raw []byte, into any) error {
	if raw == nil {
		return nil
	}
	return json.Unmarshal(raw, into)
}

// SaveState implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) SaveState(ctx context.Context, key shiftprojection.Key, state shiftprojection.PathState) error {
	projection, err1 := json.Marshal(state.Projection)
	published, err2 := json.Marshal(state.Published)
	latches, err3 := json.Marshal(state.Latches)
	if err := errors.Join(err1, err2, err3); err != nil {
		return err
	}
	_, err := queryFor(ctx, s.pool).Exec(ctx, `
		UPDATE shift_projection_states SET projection = $3, published = $4, latches = $5
		WHERE site_id = $1 AND path_id = $2`, key.SiteID, key.PathID, projection, published, latches)
	return err
}

// Projections implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) Projections(ctx context.Context, siteID string) ([]shiftprojection.Projection, error) {
	rows, err := queryFor(ctx, s.pool).Query(ctx, `
		SELECT projection FROM shift_projection_states
		WHERE site_id = $1 AND projection IS NOT NULL ORDER BY path_id`, siteID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]shiftprojection.Projection, 0)
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var p shiftprojection.Projection
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// Inputs implements ports.ShiftProjectionStore.
func (s *ShiftProjectionStore) Inputs(ctx context.Context, key shiftprojection.Key) (shiftprojection.Inputs, error) {
	var in shiftprojection.Inputs
	var err error
	if in.Backlogs, err = s.backlogs(ctx, key); err != nil {
		return in, err
	}
	if in.Headcounts, err = s.headcounts(ctx, key); err != nil {
		return in, err
	}
	var backlogSeen, headcountSeen *time.Time
	if err := queryFor(ctx, s.pool).QueryRow(ctx, `
		SELECT (SELECT max(observed_at) FROM shift_backlog_snapshots WHERE site_id = $1),
		       (SELECT max(observed_at) FROM shift_headcount_samples WHERE site_id = $1)`, key.SiteID).
		Scan(&backlogSeen, &headcountSeen); err != nil {
		return in, err
	}
	if backlogSeen != nil {
		in.SiteBacklogSeenAt = backlogSeen.UTC()
	}
	if headcountSeen != nil {
		in.SiteHeadcountSeenAt = headcountSeen.UTC()
	}
	return in, nil
}

func (s *ShiftProjectionStore) backlogs(ctx context.Context, key shiftprojection.Key) ([]shiftprojection.Backlog, error) {
	rows, err := queryFor(ctx, s.pool).Query(ctx, `
		SELECT site_id, source_path_id, observed_at, version, window_nanos, completed_units, buckets
		FROM shift_backlog_snapshots WHERE site_id = $1 AND path_id = $2 ORDER BY source_path_id`, key.SiteID, key.PathID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (shiftprojection.Backlog, error) {
		var b shiftprojection.Backlog
		var window int64
		var buckets []byte
		if err := row.Scan(&b.SiteID, &b.SourcePathID, &b.ObservedAt, &b.Version, &window, &b.CompletedUnits, &buckets); err != nil {
			return b, err
		}
		b.ObservedAt, b.Window = b.ObservedAt.UTC(), time.Duration(window)
		return b, json.Unmarshal(buckets, &b.Buckets)
	})
}

func (s *ShiftProjectionStore) headcounts(ctx context.Context, key shiftprojection.Key) ([]shiftprojection.Headcount, error) {
	rows, err := queryFor(ctx, s.pool).Query(ctx, `
		SELECT site_id, path_id, working_heads, on_break_heads, observed_at, version
		FROM shift_headcount_samples WHERE site_id = $1 AND path_id = $2 ORDER BY version`, key.SiteID, key.PathID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (shiftprojection.Headcount, error) {
		var h shiftprojection.Headcount
		err := row.Scan(&h.SiteID, &h.PathID, &h.WorkingHeads, &h.OnBreakHeads, &h.ObservedAt, &h.Version)
		h.ObservedAt = h.ObservedAt.UTC()
		return h, err
	})
}
