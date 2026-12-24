package scheduledshift_test

import (
	"errors"
	"testing"
	"time"

	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

var (
	brt       = time.FixedZone("-03", -3*3600)
	asOf      = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	nightFrom = time.Date(2026, 12, 21, 22, 0, 0, 0, brt)
	nightTo   = time.Date(2026, 12, 22, 6, 0, 0, 0, brt)
)

func scheduledParams() scheduledshift.Params {
	return scheduledshift.Params{
		ID: "shift-1", Site: "WH1", ShiftDate: "2026-12-21", Code: "NIGHT",
		StartsAt: nightFrom, EndsAt: nightTo, Version: 1, AsOf: asOf,
	}
}

func cancelledParams() scheduledshift.Params {
	return scheduledshift.Params{
		ID: "shift-1", Site: "WH1", ShiftDate: "2026-12-21", Code: "NIGHT",
		Cancelled: true, ReasonCode: "SITE_CLOSED", Version: 3, AsOf: asOf,
	}
}

func TestNewScheduledHoldsTheEventFactsInUTC(t *testing.T) {
	s, err := scheduledshift.New(scheduledParams())
	if err != nil {
		t.Fatal(err)
	}
	start, end, ok := s.Window()
	if !ok || !start.Equal(nightFrom) || !end.Equal(nightTo) {
		t.Fatalf("window = %v..%v ok=%v", start, end, ok)
	}
	if start.Location() != time.UTC || end.Location() != time.UTC || s.AsOf().Location() != time.UTC {
		t.Fatalf("instants are held in UTC, got %v %v %v", start.Location(), end.Location(), s.AsOf().Location())
	}
	assertIdentity(t, s)
}

func assertIdentity(t *testing.T, s scheduledshift.Shift) {
	t.Helper()
	if s.ID() != "shift-1" || s.Site() != "WH1" || s.ShiftDate() != "2026-12-21" || s.Code() != "NIGHT" {
		t.Fatalf("identity = %q %q %q %q", s.ID(), s.Site(), s.ShiftDate(), s.Code())
	}
	if s.Version() != 1 || s.Cancelled() || s.ReasonCode() != "" || !s.AsOf().Equal(asOf) {
		t.Fatalf("state = v%d cancelled=%v reason=%q asOf=%v", s.Version(), s.Cancelled(), s.ReasonCode(), s.AsOf())
	}
}

func TestNewCancelledHoldsNoWindowAndTheReason(t *testing.T) {
	p := cancelledParams()
	p.StartsAt, p.EndsAt = nightFrom, nightTo // a cancel carries none: ignored
	s, err := scheduledshift.New(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := s.Window(); ok {
		t.Fatal("a cancelled shift has no window")
	}
	if !s.Cancelled() || s.ReasonCode() != "SITE_CLOSED" || s.Version() != 3 {
		t.Fatalf("shift = %+v", s)
	}
}

func TestNewScheduledIgnoresAReasonCode(t *testing.T) {
	p := scheduledParams()
	p.ReasonCode = "SITE_CLOSED"
	s, err := scheduledshift.New(p)
	if err != nil {
		t.Fatal(err)
	}
	if s.ReasonCode() != "" {
		t.Fatalf("a scheduled shift has no reason code, got %q", s.ReasonCode())
	}
}

func TestNewRefusesWhatCannotBeAShift(t *testing.T) {
	cases := map[string]func(*scheduledshift.Params){
		"blank id":                 func(p *scheduledshift.Params) { p.ID = "" },
		"blank site":               func(p *scheduledshift.Params) { p.Site = "" },
		"blank code":               func(p *scheduledshift.Params) { p.Code = "" },
		"version zero":             func(p *scheduledshift.Params) { p.Version = 0 },
		"negative version":         func(p *scheduledshift.Params) { p.Version = -2 },
		"no event time":            func(p *scheduledshift.Params) { p.AsOf = time.Time{} },
		"blank date":               func(p *scheduledshift.Params) { p.ShiftDate = "" },
		"date not a date":          func(p *scheduledshift.Params) { p.ShiftDate = "21/12/2026" },
		"date with a time":         func(p *scheduledshift.Params) { p.ShiftDate = "2026-12-21T00:00:00Z" },
		"no start":                 func(p *scheduledshift.Params) { p.StartsAt = time.Time{} },
		"no end":                   func(p *scheduledshift.Params) { p.EndsAt = time.Time{} },
		"end equals start":         func(p *scheduledshift.Params) { p.EndsAt = p.StartsAt },
		"end before start":         func(p *scheduledshift.Params) { p.EndsAt = p.StartsAt.Add(-time.Minute) },
		"start finer than a micro": func(p *scheduledshift.Params) { p.StartsAt = p.StartsAt.Add(time.Nanosecond) },
		"end finer than a micro":   func(p *scheduledshift.Params) { p.EndsAt = p.EndsAt.Add(time.Nanosecond) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := scheduledParams()
			mutate(&p)
			if _, err := scheduledshift.New(p); !errors.Is(err, scheduledshift.ErrInvalid) {
				t.Fatalf("err = %v, want ErrInvalid", err)
			}
		})
	}
}

func TestNewCancelledStillNeedsItsIdentity(t *testing.T) {
	cases := map[string]func(*scheduledshift.Params){
		"blank id":   func(p *scheduledshift.Params) { p.ID = "" },
		"blank site": func(p *scheduledshift.Params) { p.Site = "" },
		"blank code": func(p *scheduledshift.Params) { p.Code = "" },
		"no version": func(p *scheduledshift.Params) { p.Version = 0 },
		"bad date":   func(p *scheduledshift.Params) { p.ShiftDate = "tomorrow" },
		"no time":    func(p *scheduledshift.Params) { p.AsOf = time.Time{} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := cancelledParams()
			mutate(&p)
			if _, err := scheduledshift.New(p); !errors.Is(err, scheduledshift.ErrInvalid) {
				t.Fatalf("err = %v, want ErrInvalid", err)
			}
		})
	}
}

func TestShiftDateIsHeldCanonical(t *testing.T) {
	p := scheduledParams()
	p.ShiftDate = "2026-12-21"
	s, _ := scheduledshift.New(p)
	if s.ShiftDate() != "2026-12-21" {
		t.Fatalf("date = %q", s.ShiftDate())
	}
}

// The apply rule table: the stored version (0 = nothing stored) against the
// incoming event, and what recording it does.
func TestSupersedesAndOutcomeAgainst(t *testing.T) {
	scheduled := func(v int64) scheduledshift.Shift {
		p := scheduledParams()
		p.Version = v
		s, err := scheduledshift.New(p)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	cancelled := func(v int64) scheduledshift.Shift {
		p := cancelledParams()
		p.Version = v
		s, err := scheduledshift.New(p)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	cases := []struct {
		name      string
		in        scheduledshift.Shift
		stored    int64
		found     bool
		supersede bool
		want      scheduledshift.Outcome
	}{
		{"first schedule", scheduled(1), 0, false, true, scheduledshift.Applied},
		{"reschedule at a higher version", scheduled(2), 1, true, true, scheduledshift.Applied},
		{"the same version again", scheduled(2), 2, true, false, scheduledshift.Stale},
		{"an older schedule arriving late", scheduled(1), 2, true, false, scheduledshift.Stale},
		{"cancel after the schedule", cancelled(3), 2, true, true, scheduledshift.Applied},
		{"cancel first is a tombstone", cancelled(3), 0, false, true, scheduledshift.Tombstoned},
		{"the same cancel again", cancelled(3), 3, true, false, scheduledshift.Stale},
		{"schedule below the tombstone", scheduled(2), 3, true, false, scheduledshift.Stale},
		{"schedule at the tombstone's version", scheduled(3), 3, true, false, scheduledshift.Stale},
		{"schedule above the tombstone resurrects", scheduled(4), 3, true, true, scheduledshift.Applied},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.in.Supersedes(c.stored); got != c.supersede {
				t.Fatalf("Supersedes(%d) = %v, want %v", c.stored, got, c.supersede)
			}
			if got := c.in.OutcomeAgainst(c.stored, c.found); got != c.want {
				t.Fatalf("OutcomeAgainst(%d, %v) = %q, want %q", c.stored, c.found, got, c.want)
			}
		})
	}
}
