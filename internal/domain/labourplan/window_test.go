package labourplan

import (
	"errors"
	"math"
	"testing"
	"time"
)

var (
	brt = time.FixedZone("-03", -3*3600)
	lis = time.FixedZone("WET/WEST", 0)
)

func TestWindowHoursHoldsAWholeAndAHalfHourWindowExactly(t *testing.T) {
	start := time.Date(2026, 12, 21, 22, 0, 0, 0, brt)
	for name, tc := range map[string]struct {
		d    time.Duration
		want float64
	}{
		"eight hours":      {8 * time.Hour, 8},
		"half an hour":     {30 * time.Minute, 0.5},
		"seven and a half": {7*time.Hour + 30*time.Minute, 7.5},
		"a quarter hour":   {8*time.Hour + 15*time.Minute, 8.25},
		"sixteen hours":    {16 * time.Hour, 16},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := WindowHours(start, start.Add(tc.d))
			if err != nil || got != tc.want {
				t.Fatalf("WindowHours = %v, %v; want %v", got, err, tc.want)
			}
			if !SameHours(start, start.Add(tc.d), got) {
				t.Fatal("the hours it returns must reach the window's end")
			}
		})
	}
}

// A night shift over a daylight saving change is 7 or 9 real hours, never the
// nominal 8: the window is the elapsed time between the two instants, which
// carry the offsets in force at each (the producer's start and end offsets
// differ across the change). Fixed zones stand in for Europe/Lisbon: the
// tests never read or assign a system zone.
func TestWindowHoursIsTheElapsedTimeAcrossADaylightSavingChange(t *testing.T) {
	wet := time.FixedZone("WET", 0)
	west := time.FixedZone("WEST", 3600)
	// Clocks went forward at 01:00 UTC on 2027-03-28: 22:00 WET -> 06:00 WEST is 7 hours.
	if got, err := WindowHours(time.Date(2027, 3, 27, 22, 0, 0, 0, wet), time.Date(2027, 3, 28, 6, 0, 0, 0, west)); err != nil || got != 7 {
		t.Fatalf("spring forward: WindowHours = %v, %v; want 7", got, err)
	}
	// Clocks went back at 01:00 UTC on 2027-10-31: 22:00 WEST -> 06:00 WET is 9 hours.
	if got, err := WindowHours(time.Date(2027, 10, 30, 22, 0, 0, 0, west), time.Date(2027, 10, 31, 6, 0, 0, 0, wet)); err != nil || got != 9 {
		t.Fatalf("fall back: WindowHours = %v, %v; want 9", got, err)
	}
}

// Every whole-minute window up to the producer's 16 hour ceiling (its window
// instants are whole minutes) is held exactly, 960 windows and none refused;
// 918 are the plain quotient and 42 (8h10m among them) need the neighbouring
// double, because the quotient stops one nanosecond short of the end.
func TestWindowHoursHoldsEveryWholeMinuteWindowUpToSixteenHours(t *testing.T) {
	start := time.Date(2026, 12, 21, 22, 0, 0, 0, brt)
	plain, nudged := 0, 0
	for m := 1; m <= 16*60; m++ {
		d := time.Duration(m) * time.Minute
		end := start.Add(d)
		hours, err := WindowHours(start, end)
		if err != nil || !ShiftEnd(start, hours).Equal(end) {
			t.Fatalf("%d minutes: hours=%v err=%v", m, hours, err)
		}
		if hours == float64(d)/float64(time.Hour) {
			plain++
		} else {
			nudged++
		}
	}
	if plain != 918 || nudged != 42 {
		t.Fatalf("plain=%d nudged=%d, want 918 and 42", plain, nudged)
	}
}

func TestWindowHoursNudgesAnEightHourTenMinuteWindowByOneUlp(t *testing.T) {
	start := time.Date(2026, 12, 21, 22, 0, 0, 0, time.UTC)
	end := start.Add(8*time.Hour + 10*time.Minute)
	quotient := float64(8*time.Hour+10*time.Minute) / float64(time.Hour)
	got, err := WindowHours(start, end)
	if err != nil || got != math.Nextafter(quotient, math.Inf(1)) || ShiftEnd(start, quotient).Equal(end) {
		t.Fatalf("WindowHours = %v, %v; want the next double above %v (the quotient itself ends a nanosecond short)", got, err, quotient)
	}
}

// A window no double reaches is refused, never rounded or truncated: a double
// has fewer digits than the nanoseconds of a 1000 day window plus a microsecond.
func TestWindowHoursRefusesAWindowItCannotHoldExactly(t *testing.T) {
	start := time.Date(2026, 12, 21, 22, 0, 0, 0, time.UTC)
	end := start.Add(1000*24*time.Hour + time.Microsecond)
	if hours, err := WindowHours(start, end); !errors.Is(err, ErrWindowUnrepresentable) || hours != 0 {
		t.Fatalf("WindowHours = %v, %v; want ErrWindowUnrepresentable", hours, err)
	}
}

func TestWindowHoursRefusesAnEmptyOrBackwardsWindow(t *testing.T) {
	start := time.Date(2026, 12, 21, 22, 0, 0, 0, time.UTC)
	for _, end := range []time.Time{start, start.Add(-time.Hour)} {
		if _, err := WindowHours(start, end); !errors.Is(err, ErrInvalidHours) {
			t.Fatalf("WindowHours(%v) err = %v, want ErrInvalidHours", end, err)
		}
	}
}

func TestSameHoursReadsHoursThroughShiftEnd(t *testing.T) {
	start := time.Date(2026, 12, 21, 22, 0, 0, 0, brt)
	end := start.Add(8 * time.Hour)
	if !SameHours(start, end, 8) || SameHours(start, end, 7.5) || SameHours(start, end, 8.25) {
		t.Fatal("SameHours must be true exactly for the hours that reach the end")
	}
	if !SameHours(start, end.In(lis), 8) {
		t.Fatal("the zone of the end instant is irrelevant")
	}
}

func TestSpecValidateWindowSource(t *testing.T) {
	base := Spec{SiteID: "S", ShiftID: "N", PathID: "PICK", PlannedHeads: 1, RateUnitsPerHour: 10, Hours: 8, InstalledStations: 2, HeadsSource: HeadsFromRequest}
	for name, tc := range map[string]struct {
		id     string
		source WindowSource
		ok     bool
	}{
		"none named, none set":                {"", "", true},
		"named with a caller window":          {"s1", WindowFromCaller, true},
		"named with a scheduled-shift window": {"s1", WindowFromScheduledShift, true},
		"named with no source":                {"s1", "", false},
		"named with the event-time source":    {"s1", WindowFromEventTime, false},
		"named with an unknown source":        {"s1", "magic", false},
		"a source with none named":            {"", WindowFromCaller, false},
	} {
		t.Run(name, func(t *testing.T) {
			s := base
			s.ScheduledShiftID, s.WindowSource = tc.id, tc.source
			_, _, err := New(s, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
			if tc.ok != (err == nil) || (!tc.ok && !errors.Is(err, ErrUnknownWindowSource)) {
				t.Fatalf("New err = %v, want ok=%v", err, tc.ok)
			}
			if _, err := Rehydrate(s, 1); tc.ok != (err == nil) {
				t.Fatalf("Rehydrate err = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

// Naming a scheduled shift (or a different one, or none) is a change of the
// plan: a new version and an event; the same name again changes nothing.
func TestReviseTreatsTheScheduledShiftAsContent(t *testing.T) {
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	s := Spec{SiteID: "S", ShiftID: "N", PathID: "PICK", PlannedHeads: 1, RateUnitsPerHour: 10, Hours: 8, InstalledStations: 2, HeadsSource: HeadsFromRequest}
	p, _, err := New(s, at)
	if err != nil {
		t.Fatal(err)
	}
	named := s
	named.ScheduledShiftID, named.WindowSource = "s1", WindowFromScheduledShift
	for i, tc := range []struct {
		spec    Spec
		changed bool
		version int64
	}{
		{named, true, 2},
		{named, false, 2},
		// Where the window came from is a provenance, not content: the same
		// window typed explicitly is the same plan (docs/adr/0029 decision 4).
		{func() Spec { n := named; n.WindowSource = WindowFromCaller; return n }(), false, 2},
		{func() Spec { n := named; n.ScheduledShiftID = "s2"; n.WindowSource = WindowFromCaller; return n }(), true, 3},
		{s, true, 4},
	} {
		ev, changed, err := p.Revise(tc.spec, at)
		if err != nil || changed != tc.changed || p.Version() != tc.version {
			t.Fatalf("step %d: changed=%v version=%d err=%v; want %v, %d", i, changed, p.Version(), err, tc.changed, tc.version)
		}
		if changed && ev.ScheduledShiftID != tc.spec.ScheduledShiftID {
			t.Fatalf("step %d: event names %q, plan names %q", i, ev.ScheduledShiftID, tc.spec.ScheduledShiftID)
		}
	}
}

// A window that is not a whole number of minutes is held to its own second,
// never rounded to the minute: 8h0m30s is 8.008333... hours that reach the end,
// and 8h0m is a different window.
func TestWindowHoursHoldsAWindowToItsOwnSecond(t *testing.T) {
	start := time.Date(2026, 12, 21, 22, 0, 0, 0, time.UTC)
	for _, d := range []time.Duration{8*time.Hour + 30*time.Second, 8*time.Hour + 29*time.Second, 7*time.Hour + 59*time.Minute + 31*time.Second, 90 * time.Second} {
		end := start.Add(d)
		hours, err := WindowHours(start, end)
		if err != nil {
			t.Fatalf("%v: %v", d, err)
		}
		if got := ShiftEnd(start, hours); !got.Equal(end) {
			t.Errorf("%v: ShiftEnd(start, %v) = %v, want %v", d, hours, got, end)
		}
		if ShiftEnd(start, hours).Equal(start.Add(d.Round(time.Minute))) {
			t.Errorf("%v: the window was rounded to the minute", d)
		}
	}
}
