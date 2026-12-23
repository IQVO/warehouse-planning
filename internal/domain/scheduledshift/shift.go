// Package scheduledshift holds the local copy of workforce-scheduling's
// scheduled shift (docs/adr/0029): one Shift per scheduled shift id, the dated
// window a labour plan reads, fed only by its ShiftScheduled and ShiftCancelled
// integration events. Every event carries the shift's monotonic version, so the
// one rule of the copy is Supersedes: an event is applied only when its version
// is HIGHER than the stored one, whatever order the events arrive in.
//
// A ShiftCancelled that arrives before any ShiftScheduled is kept as a
// tombstone, a cancelled Shift at the cancel's version: a ShiftScheduled of a
// lower or equal version is then refused by the same rule. The producer says a
// cancel is terminal (no higher ShiftScheduled follows it); the copy does not
// need to trust that, because a higher version simply supersedes the tombstone.
//
// The package performs NO I/O and imports nothing from this module.
package scheduledshift

import (
	"errors"
	"fmt"
	"time"
)

// Outcome says what applying one event did to the copy.
type Outcome string

// The outcomes of recording one event in the copy.
const (
	// Applied: the shift was inserted or replaced by a higher version.
	Applied Outcome = "applied"
	// Stale: the stored version is equal or higher; nothing changed.
	Stale Outcome = "stale"
	// Tombstoned: a cancel for a shift the copy had never seen was stored as
	// a tombstone (it changes nothing a reader sees until the schedule
	// arrives, which a lower version can no longer replace).
	Tombstoned Outcome = "tombstoned"
)

// ErrInvalid is returned (wrapped, with the field) when an event cannot be a
// scheduled shift: a blank id, site or code, a shift date that is not a
// YYYY-MM-DD date, a version below 1, a missing event time, or a window that
// does not end after it starts. Retrying cannot fix it: the consumer
// dead-letters it.
var ErrInvalid = errors.New("scheduledshift: invalid scheduled shift")

// Shift is one scheduled shift at one version, as workforce-scheduling
// published it. A cancelled Shift holds no window.
type Shift struct {
	id         string
	site       string
	shiftDate  string
	code       string
	startsAt   time.Time
	endsAt     time.Time
	cancelled  bool
	reasonCode string
	version    int64
	asOf       time.Time
}

// Params carries everything New needs. StartsAt and EndsAt are required for a
// scheduled shift and ignored for a cancelled one.
type Params struct {
	ID        string
	Site      string
	ShiftDate string // YYYY-MM-DD, the local date of the shift at the site
	Code      string // the shift pattern code, the legacy shift_id vocabulary
	StartsAt  time.Time
	EndsAt    time.Time
	Cancelled bool
	// ReasonCode is the code a cancel carried (never free text); empty for a
	// scheduled shift.
	ReasonCode string
	Version    int64
	// AsOf is the CloudEvents `time` of the event that carried the state.
	AsOf time.Time
}

// New validates p and builds a Shift. The instants are held in UTC at
// microsecond precision (the column's); an instant with finer precision is
// refused, never truncated.
func New(p Params) (Shift, error) {
	switch {
	case p.ID == "":
		return Shift{}, fmt.Errorf("%w: scheduled_shift_id is required", ErrInvalid)
	case p.Site == "":
		return Shift{}, fmt.Errorf("%w: site is required", ErrInvalid)
	case p.Code == "":
		return Shift{}, fmt.Errorf("%w: shift_code is required", ErrInvalid)
	case p.Version < 1:
		return Shift{}, fmt.Errorf("%w: version must be at least 1", ErrInvalid)
	case p.AsOf.IsZero():
		return Shift{}, fmt.Errorf("%w: the event time is required", ErrInvalid)
	}
	day, err := time.Parse(time.DateOnly, p.ShiftDate)
	if err != nil {
		return Shift{}, fmt.Errorf("%w: shift_date must be YYYY-MM-DD", ErrInvalid)
	}
	s := Shift{
		id: p.ID, site: p.Site, shiftDate: day.Format(time.DateOnly), code: p.Code,
		cancelled: p.Cancelled, version: p.Version, asOf: p.AsOf.UTC(),
	}
	if p.Cancelled {
		s.reasonCode = p.ReasonCode
		return s, nil
	}
	if p.StartsAt.IsZero() || p.EndsAt.IsZero() {
		return Shift{}, fmt.Errorf("%w: starts_at and ends_at are required", ErrInvalid)
	}
	if !p.StartsAt.Equal(p.StartsAt.Truncate(time.Microsecond)) || !p.EndsAt.Equal(p.EndsAt.Truncate(time.Microsecond)) {
		return Shift{}, fmt.Errorf("%w: starts_at and ends_at hold at most microseconds", ErrInvalid)
	}
	if !p.EndsAt.After(p.StartsAt) {
		return Shift{}, fmt.Errorf("%w: ends_at must be after starts_at", ErrInvalid)
	}
	s.startsAt, s.endsAt = p.StartsAt.UTC(), p.EndsAt.UTC()
	return s, nil
}

// ID is the scheduled shift id (the CloudEvents subject and the Kafka key).
func (s Shift) ID() string { return s.id }

// Site is the site code.
func (s Shift) Site() string { return s.site }

// ShiftDate is the local date of the shift at the site, YYYY-MM-DD.
func (s Shift) ShiftDate() string { return s.shiftDate }

// Code is the shift pattern code.
func (s Shift) Code() string { return s.code }

// Cancelled reports a cancelled shift (a tombstone when no schedule was seen).
func (s Shift) Cancelled() bool { return s.cancelled }

// ReasonCode is the cancel's reason code; empty for a scheduled shift.
func (s Shift) ReasonCode() string { return s.reasonCode }

// Version is the shift's version.
func (s Shift) Version() int64 { return s.version }

// AsOf is the CloudEvents time of the event that carried the state.
func (s Shift) AsOf() time.Time { return s.asOf }

// Window returns the shift's [start, end) in UTC; ok is false for a cancelled
// shift, which has none.
func (s Shift) Window() (start, end time.Time, ok bool) {
	if s.cancelled {
		return time.Time{}, time.Time{}, false
	}
	return s.startsAt, s.endsAt, true
}

// Supersedes reports whether this shift replaces a stored one at
// storedVersion (0 when none is stored): only a HIGHER version does. An equal
// version is a replay of the same fact and a lower one is an older fact that
// arrived late, which is the producer's contract (keep the highest version,
// never apply by receive order).
func (s Shift) Supersedes(storedVersion int64) bool { return s.version > storedVersion }

// OutcomeAgainst is what recording s over the stored shift does: Stale when it
// does not supersede it, Tombstoned when it is a cancel and nothing is stored
// (found is false), Applied otherwise. Both adapters report it, the Postgres
// one through the shape of its upsert.
func (s Shift) OutcomeAgainst(stored int64, found bool) Outcome {
	switch {
	case found && !s.Supersedes(stored):
		return Stale
	case !found && s.cancelled:
		return Tombstoned
	default:
		return Applied
	}
}
