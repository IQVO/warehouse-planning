package inbound

import (
	"math/rand"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var propBase = time.Date(2026, 10, 5, 8, 0, 0, 0, time.UTC)

func propWindowAt(h int) (time.Time, time.Time) {
	return propBase.Add(time.Duration(h) * time.Hour), propBase.Add(time.Duration(h+1) * time.Hour)
}

// propEvents draws the history of ONE appointment: versions 1..n in a random order of kinds, at most one
// Booked (INBOUND with 1-3 ASNs), the rest Rescheduled, Cancelled or NoShow, each with its own as-of.
func propEvents(t *rapid.T) []Appointment {
	n := rapid.IntRange(1, 6).Draw(t, "n")
	bookedAt := rapid.IntRange(1, n).Draw(t, "bookedAt")
	var events []Appointment
	for v := 1; v <= n; v++ {
		asOf := propBase.Add(time.Duration(v) * time.Minute)
		start, end := propWindowAt(rapid.IntRange(0, 5).Draw(t, "hour"))
		var (
			a   Appointment
			err error
		)
		if v == bookedAt {
			a, err = NewBooked(BookedParams{
				AppointmentID: "A1", Location: "S1", Direction: DirectionInbound, WindowStart: start, WindowEnd: end,
				ASNCount: rapid.IntRange(1, 3).Draw(t, "asn"), Version: int64(v), AsOf: asOf,
			})
		} else {
			switch rapid.IntRange(0, 2).Draw(t, "kind") {
			case 0:
				a, err = NewRescheduled("A1", "S1", start, end, int64(v), asOf)
			case 1:
				a, err = NewCancelled("A1", "S1", int64(v), asOf)
			default:
				a, err = NewNoShow("A1", "S1", DirectionInbound, int64(v), asOf)
			}
		}
		if err != nil {
			t.Fatalf("build event v%d: %v", v, err)
		}
		events = append(events, a)
	}
	return events
}

func propApply(events []Appointment) Appointment {
	var stored *Appointment
	for _, e := range events {
		out, _ := Resolve(stored, e)
		stored = &out
	}
	return *stored
}

// TestResolveOrderIndependenceProp: the stored status, version, as-of, direction, ASN count and the
// demand are the same whatever order an appointment's events arrive in (docs/adr/0020), and for a
// BOOKED outcome so is the window.
func TestResolveOrderIndependenceProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		events := propEvents(t)
		shuffled := append([]Appointment(nil), events...)
		rand.New(rand.NewSource(rapid.Int64().Draw(t, "seed"))).Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		inOrder, shuffledState := propApply(events), propApply(shuffled)
		if inOrder.Status() != shuffledState.Status() || inOrder.Version() != shuffledState.Version() || !inOrder.AsOf().Equal(shuffledState.AsOf()) ||
			inOrder.Direction() != shuffledState.Direction() || inOrder.ASNCount() != shuffledState.ASNCount() {
			t.Fatalf("in order %+v, shuffled %+v", inOrder, shuffledState)
		}
		if inOrder.Status() == StatusBooked && (!inOrder.WindowStart().Equal(shuffledState.WindowStart()) || !inOrder.WindowEnd().Equal(shuffledState.WindowEnd())) {
			t.Fatalf("BOOKED window differs: %v-%v vs %v-%v", inOrder.WindowStart(), inOrder.WindowEnd(), shuffledState.WindowStart(), shuffledState.WindowEnd())
		}
		lo, hi := propBase.Add(-time.Hour), propBase.Add(48*time.Hour)
		if inOrder.CountsIn(lo, hi) != shuffledState.CountsIn(lo, hi) {
			t.Fatalf("demand depends on the arrival order: %v vs %v", inOrder, shuffledState)
		}
		if got := inOrder.Version(); got != int64(len(events)) {
			t.Fatalf("stored version %d, want the newest %d", got, len(events))
		}
	})
}

// TestResolveRedeliveryProp: delivering any event again, or an older one, changes nothing.
func TestResolveRedeliveryProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		events := propEvents(t)
		settled := propApply(events)
		again := events[rapid.IntRange(0, len(events)-1).Draw(t, "again")]
		out, changed := Resolve(&settled, again)
		if changed || out != settled {
			t.Fatalf("redelivering %+v changed %+v into %+v", again, settled, out)
		}
	})
}

// propSite draws up to eight single-version appointments of one site (INBOUND or OUTBOUND, some
// cancelled) and the newest as-of among them.
func propSite(t *rapid.T) ([]Appointment, time.Time) {
	n := rapid.IntRange(0, 8).Draw(t, "n")
	var appts []Appointment
	var newest time.Time
	for i := range n {
		start, end := propWindowAt(rapid.IntRange(0, 5).Draw(t, "hour"))
		asOf := propBase.Add(time.Duration(rapid.IntRange(1, 500).Draw(t, "asOf")) * time.Minute)
		dir := rapid.SampledFrom([]Direction{DirectionInbound, DirectionOutbound}).Draw(t, "dir")
		a, err := NewBooked(BookedParams{AppointmentID: string(rune('a' + i)), Location: "S1", Direction: dir, WindowStart: start, WindowEnd: end, ASNCount: 2, Version: 1, AsOf: asOf})
		if err != nil {
			t.Fatal(err)
		}
		if rapid.Bool().Draw(t, "cancel") {
			c, _ := NewCancelled(a.ID(), "S1", 2, asOf)
			a, _ = Resolve(&a, c)
		}
		if a.AsOf().After(newest) {
			newest = a.AsOf()
		}
		appts = append(appts, a)
	}
	return appts, newest
}

// TestSummarizeProp: Summarize counts exactly the INBOUND BOOKED appointments whose window STARTS in
// [start, end); adjacent windows partition the count; AsOf is the newest as-of of any appointment.
func TestSummarizeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		appts, newest := propSite(t)
		from := propBase.Add(time.Duration(rapid.IntRange(0, 4).Draw(t, "from")) * time.Hour)
		mid := from.Add(time.Duration(rapid.IntRange(1, 2).Draw(t, "mid")) * time.Hour)
		to := mid.Add(time.Duration(rapid.IntRange(1, 2).Draw(t, "to")) * time.Hour)
		whole, left, right := Summarize(appts, from, to), Summarize(appts, from, mid), Summarize(appts, mid, to)
		if whole.Appointments != left.Appointments+right.Appointments || whole.ASNs != left.ASNs+right.ASNs {
			t.Fatalf("[%v,%v) = %+v but halves are %+v and %+v", from, to, whole, left, right)
		}
		want := 0
		for _, a := range appts {
			if a.Direction() == DirectionInbound && a.Status() == StatusBooked && !a.WindowStart().Before(from) && a.WindowStart().Before(to) {
				want++
			}
		}
		if whole.Appointments != want || whole.ASNs != 2*want {
			t.Fatalf("counted %+v, want %d appointments", whole, want)
		}
		if !whole.AsOf.Equal(newest) {
			t.Fatalf("AsOf %v, want the newest %v", whole.AsOf, newest)
		}
	})
}

// TestNewBookedValidationProp: a booking is built exactly when every key field is present, the
// direction is known, the window is non-empty, and an INBOUND booking names at least one ASN.
// Each field is drawn mostly valid, so every single defect (and the ASN rule) is reached.
func TestNewBookedValidationProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := BookedParams{
			AppointmentID: rapid.SampledFrom([]string{"A", "A", "A", "A", ""}).Draw(t, "id"),
			Location:      rapid.SampledFrom([]string{"S", "S", "S", "S", ""}).Draw(t, "loc"),
			Direction:     rapid.SampledFrom([]Direction{DirectionInbound, DirectionInbound, DirectionInbound, DirectionOutbound, "", "SIDEWAYS"}).Draw(t, "dir"),
			WindowStart:   propBase,
			WindowEnd:     propBase.Add(time.Duration(rapid.SampledFrom([]int{1, 1, 1, 0, -1}).Draw(t, "len")) * time.Hour),
			ASNCount:      rapid.SampledFrom([]int{0, 1, 1, 2}).Draw(t, "asn"),
			Version:       int64(rapid.SampledFrom([]int{1, 1, 1, 2, 0}).Draw(t, "ver")),
			AsOf:          propBase,
		}
		if rapid.IntRange(0, 9).Draw(t, "zeroStart") == 0 {
			p.WindowStart = time.Time{}
		}
		_, err := NewBooked(p)
		valid := p.AppointmentID != "" && p.Location != "" && p.Version >= 1 && p.Direction.Valid() &&
			!p.WindowStart.IsZero() && p.WindowEnd.After(p.WindowStart) && (p.Direction != DirectionInbound || p.ASNCount >= 1)
		if (err == nil) != valid {
			t.Fatalf("NewBooked(%+v) = %v, valid=%v", p, err, valid)
		}
	})
}
