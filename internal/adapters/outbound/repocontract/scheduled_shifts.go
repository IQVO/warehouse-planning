package repocontract

import (
	"testing"
	"time"

	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

// RunScheduledShifts runs the ports.ScheduledShiftRepository contract
// (docs/adr/0029) against one adapter: the memory test double and the Postgres
// adapter must answer it identically. newRepo returns an EMPTY repository per
// call.
func RunScheduledShifts(t *testing.T, newRepo func(*testing.T) ports.ScheduledShiftRepository) {
	t.Helper()
	for _, c := range scheduledShiftCases {
		t.Run(c.name, func(t *testing.T) { c.run(t, newRepo(t)) })
	}
}

// A night shift in a zone away from UTC: the window must come back as the same
// instants, and its local date is the producer's shift_date, never recomputed.
var (
	nightZone = time.FixedZone("-03", -3*3600)
	nightFrom = time.Date(2026, 12, 21, 22, 0, 0, 0, nightZone)
	nightTo   = time.Date(2026, 12, 22, 6, 0, 0, 0, nightZone)
)

func scheduledAt(t *testing.T, id string, version int64, from, to time.Time) scheduledshift.Shift {
	t.Helper()
	s, err := scheduledshift.New(scheduledshift.Params{
		ID: id, Site: "WH1", ShiftDate: "2026-12-21", Code: "NIGHT",
		StartsAt: from, EndsAt: to, Version: version, AsOf: T0.Add(time.Duration(version) * time.Minute),
	})
	noErr(t, err)
	return s
}

// cancelledAt is the cancel of shift s1, always at version 3 (the producer's
// example: schedule, reschedule, cancel).
func cancelledAt(t *testing.T) scheduledshift.Shift {
	t.Helper()
	s, err := scheduledshift.New(scheduledshift.Params{
		ID: "s1", Site: "WH1", ShiftDate: "2026-12-21", Code: "NIGHT", Cancelled: true, ReasonCode: "SITE_CLOSED",
		Version: 3, AsOf: T0.Add(3 * time.Minute),
	})
	noErr(t, err)
	return s
}

func recordShift(t *testing.T, repo ports.ScheduledShiftRepository, s scheduledshift.Shift) scheduledshift.Outcome {
	t.Helper()
	got, err := repo.Record(ctx, s)
	noErr(t, err)
	return got
}

func shiftOf(t *testing.T, repo ports.ScheduledShiftRepository, id string) *scheduledshift.Shift {
	t.Helper()
	s, found, err := repo.Get(ctx, id)
	noErr(t, err)
	if !found {
		if s != nil {
			t.Fatalf("Get(%q) = (%+v, false)", id, s)
		}
		return nil
	}
	return s
}

type scheduledShiftCase struct {
	name string
	run  func(*testing.T, ports.ScheduledShiftRepository)
}

var scheduledShiftCases = []scheduledShiftCase{
	{"a shift is stored with its window as the same instants, its date, code, site and version", func(t *testing.T, repo ports.ScheduledShiftRepository) {
		eq(t, "outcome", recordShift(t, repo, scheduledAt(t, "s1", 1, nightFrom, nightTo)), scheduledshift.Applied)
		got := shiftOf(t, repo, "s1")
		if got == nil {
			t.Fatal("the stored shift is not found")
		}
		start, end, ok := got.Window()
		eq(t, "has a window", ok, true)
		eq(t, "starts_at", start.Equal(nightFrom), true)
		eq(t, "ends_at", end.Equal(nightTo), true)
		eq(t, "site", got.Site(), "WH1")
		eq(t, "shift_date", got.ShiftDate(), "2026-12-21")
		eq(t, "shift_code", got.Code(), "NIGHT")
		eq(t, "version", got.Version(), int64(1))
		eq(t, "cancelled", got.Cancelled(), false)
		eq(t, "as_of", got.AsOf().Equal(T0.Add(time.Minute)), true)
	}},
	{"an unknown shift is not found", func(t *testing.T, repo ports.ScheduledShiftRepository) {
		eq(t, "unknown", shiftOf(t, repo, "nope") == nil, true)
	}},
	{"a microsecond instant round-trips exactly", func(t *testing.T, repo ports.ScheduledShiftRepository) {
		from := time.Date(2026, 12, 21, 22, 0, 0, 123456000, nightZone)
		recordShift(t, repo, scheduledAt(t, "s1", 1, from, from.Add(8*time.Hour+time.Microsecond)))
		start, end, _ := shiftOf(t, repo, "s1").Window()
		eq(t, "starts_at", start.Equal(from), true)
		eq(t, "ends_at", end.Equal(from.Add(8*time.Hour+time.Microsecond)), true)
	}},
	{"a higher version replaces the window (a reschedule)", func(t *testing.T, repo ports.ScheduledShiftRepository) {
		recordShift(t, repo, scheduledAt(t, "s1", 1, nightFrom, nightTo))
		later := nightFrom.Add(time.Hour)
		eq(t, "outcome", recordShift(t, repo, scheduledAt(t, "s1", 2, later, nightTo.Add(time.Hour))), scheduledshift.Applied)
		got := shiftOf(t, repo, "s1")
		start, _, _ := got.Window()
		eq(t, "version", got.Version(), int64(2))
		eq(t, "starts_at", start.Equal(later), true)
	}},
	{"an equal or lower version changes nothing", func(t *testing.T, repo ports.ScheduledShiftRepository) {
		recordShift(t, repo, scheduledAt(t, "s1", 2, nightFrom, nightTo))
		for _, v := range []int64{1, 2} {
			eq(t, "outcome", recordShift(t, repo, scheduledAt(t, "s1", v, nightFrom.Add(3*time.Hour), nightTo.Add(3*time.Hour))), scheduledshift.Stale)
		}
		got := shiftOf(t, repo, "s1")
		start, _, _ := got.Window()
		eq(t, "version", got.Version(), int64(2))
		eq(t, "starts_at", start.Equal(nightFrom), true)
	}},
	{"a cancel after the schedule replaces it and holds no window", func(t *testing.T, repo ports.ScheduledShiftRepository) {
		recordShift(t, repo, scheduledAt(t, "s1", 2, nightFrom, nightTo))
		eq(t, "outcome", recordShift(t, repo, cancelledAt(t)), scheduledshift.Applied)
		got := shiftOf(t, repo, "s1")
		_, _, ok := got.Window()
		eq(t, "cancelled", got.Cancelled(), true)
		eq(t, "has a window", ok, false)
		eq(t, "reason", got.ReasonCode(), "SITE_CLOSED")
		eq(t, "version", got.Version(), int64(3))
	}},
	{"a cancel that arrives first is a tombstone and refuses a lower or equal schedule", func(t *testing.T, repo ports.ScheduledShiftRepository) {
		eq(t, "outcome", recordShift(t, repo, cancelledAt(t)), scheduledshift.Tombstoned)
		for _, v := range []int64{1, 2, 3} {
			eq(t, "outcome", recordShift(t, repo, scheduledAt(t, "s1", v, nightFrom, nightTo)), scheduledshift.Stale)
		}
		got := shiftOf(t, repo, "s1")
		eq(t, "cancelled", got.Cancelled(), true)
		eq(t, "version", got.Version(), int64(3))
		eq(t, "a tombstone keeps its identity", got.Site()+got.ShiftDate()+got.Code(), "WH12026-12-21NIGHT")
	}},
	{"a schedule above the tombstone's version supersedes it", func(t *testing.T, repo ports.ScheduledShiftRepository) {
		recordShift(t, repo, cancelledAt(t))
		eq(t, "outcome", recordShift(t, repo, scheduledAt(t, "s1", 4, nightFrom, nightTo)), scheduledshift.Applied)
		got := shiftOf(t, repo, "s1")
		eq(t, "cancelled", got.Cancelled(), false)
		eq(t, "version", got.Version(), int64(4))
	}},
	{"the same cancel again is stale", func(t *testing.T, repo ports.ScheduledShiftRepository) {
		recordShift(t, repo, cancelledAt(t))
		eq(t, "outcome", recordShift(t, repo, cancelledAt(t)), scheduledshift.Stale)
	}},
	{"shifts are independent by id, compared byte for byte", func(t *testing.T, repo ports.ScheduledShiftRepository) {
		recordShift(t, repo, scheduledAt(t, "Shift-A", 5, nightFrom, nightTo))
		eq(t, "a different case is another shift", recordShift(t, repo, scheduledAt(t, "shift-a", 1, nightFrom, nightTo)), scheduledshift.Applied)
		eq(t, "first", shiftOf(t, repo, "Shift-A").Version(), int64(5))
		eq(t, "second", shiftOf(t, repo, "shift-a").Version(), int64(1))
	}},
}
