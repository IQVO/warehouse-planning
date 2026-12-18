package workloadforecast

import (
	"errors"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var propT0 = time.Date(2026, 10, 5, 8, 0, 0, 0, time.UTC)

func propBuckets(t *rapid.T) []Bucket {
	n := rapid.IntRange(1, 5).Draw(t, "n")
	out := make([]Bucket, n)
	for i := range out {
		out[i] = Bucket{CPT: propT0.Add(time.Duration(rapid.IntRange(0, 6).Draw(t, "cpt")) * time.Hour), Quantity: int64(rapid.IntRange(0, 500).Draw(t, "qty"))}
	}
	return out
}

type forecastHarness struct {
	f       *Forecast
	buckets []Bucket
	version int64
	at      time.Time
	tick    int
}

func (h *forecastHarness) receive(t *rapid.T) {
	h.tick++
	at := propT0.Add(time.Duration(h.tick) * time.Minute)
	var next []Bucket
	if rapid.Bool().Draw(t, "same") {
		next = slices.Clone(h.buckets)
	} else {
		next = propBuckets(t)
	}
	path := rapid.SampledFrom([]string{"pick", " PICK ", "Pick"}).Draw(t, "path")
	sameAsStored := slices.EqualFunc(next, h.buckets, func(a, b Bucket) bool { return a.CPT.Equal(b.CPT) && a.Quantity == b.Quantity })

	ev, changed, err := h.f.Receive("S1", path, next, at)
	if err != nil || changed == sameAsStored {
		t.Fatalf("Receive = %+v changed=%v err=%v, stored-equal=%v", ev, changed, err, sameAsStored)
	}
	if changed {
		h.buckets, h.version, h.at = slices.Clone(next), h.version+1, at
		if ev.Version != h.version || ev.BucketCount != len(next) {
			t.Fatalf("event %+v, model version %d with %d buckets", ev, h.version, len(next))
		}
	}
}

func (h *forecastHarness) refuse(t *rapid.T) {
	at := propT0.Add(time.Hour)
	var err error
	var want error
	switch rapid.IntRange(0, 4).Draw(t, "defect") {
	case 0:
		_, _, err = h.f.Receive("S2", "PICK", h.buckets, at)
		want = ErrIdentityMismatch
	case 1:
		_, _, err = h.f.Receive("S1", "PACK", h.buckets, at)
		want = ErrIdentityMismatch
	case 2:
		_, _, err = h.f.Receive("S1", "PICK", nil, at)
		want = ErrNoBuckets
	case 3:
		_, _, err = h.f.Receive("S1", "PICK", []Bucket{{CPT: propT0, Quantity: -1}}, at)
		want = ErrNegativeQuantity
	default:
		_, _, err = h.f.Receive("S1", "PICK", []Bucket{{Quantity: 1}}, at)
		want = ErrMissingCPT
	}
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

func (h *forecastHarness) check(t *rapid.T) {
	if h.f.Version() != h.version || !slices.EqualFunc(h.f.Buckets(), h.buckets, func(a, b Bucket) bool { return a.CPT.Equal(b.CPT) && a.Quantity == b.Quantity }) {
		t.Fatalf("forecast v%d %v, model v%d %v (a refused or equal receipt must change nothing)", h.f.Version(), h.f.Buckets(), h.version, h.buckets)
	}
	if !h.f.ReceivedAt().Equal(h.at) || h.f.PathID() != "PICK" {
		t.Fatalf("receivedAt %v path %q, model %v PICK", h.f.ReceivedAt(), h.f.PathID(), h.at)
	}
	var total int64
	for _, b := range h.buckets {
		total += b.Quantity
	}
	if h.f.TotalQuantity() != total {
		t.Fatalf("TotalQuantity %d, model %d", h.f.TotalQuantity(), total)
	}
	// the buckets handed out are a copy
	got := h.f.Buckets()
	got[0].Quantity += 99
	if h.f.Buckets()[0].Quantity == got[0].Quantity {
		t.Fatal("Buckets() exposes the forecast's own slice")
	}
}

// TestForecastReceiveModelProp: any sequence of receipts (same buckets, new buckets, any spelling of
// the path, refused ones) keeps the model's buckets and version: only a changed bucket list bumps the
// version and the receipt time; a refused receipt changes nothing.
func TestForecastReceiveModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		first := propBuckets(t)
		f, ev, err := New("S1", " pick", first, propT0)
		if err != nil || ev.Version != 1 {
			t.Fatalf("New: %v %+v", err, ev)
		}
		h := &forecastHarness{f: f, buckets: slices.Clone(first), version: 1, at: propT0}
		t.Repeat(map[string]func(*rapid.T){"receive": h.receive, "refuse": h.refuse, "": h.check})
	})
}

// TestQuantityDueInPartitionProp: the window is start-inclusive, end-exclusive, so adjacent windows
// partition both the quantity and the bucket count of a forecast.
func TestQuantityDueInPartitionProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		f, _, err := New("S1", "PICK", propBuckets(t), propT0)
		if err != nil {
			t.Fatal(err)
		}
		a := propT0.Add(time.Duration(rapid.IntRange(-1, 3).Draw(t, "a")) * time.Hour)
		b := a.Add(time.Duration(rapid.IntRange(0, 3).Draw(t, "b")) * time.Hour)
		c := b.Add(time.Duration(rapid.IntRange(0, 4).Draw(t, "c")) * time.Hour)
		qAC, nAC := f.QuantityDueIn(a, c)
		qAB, nAB := f.QuantityDueIn(a, b)
		qBC, nBC := f.QuantityDueIn(b, c)
		if qAC != qAB+qBC || nAC != nAB+nBC {
			t.Fatalf("[%v,%v) = %d/%d but [a,b) %d/%d + [b,c) %d/%d", a, c, qAC, nAC, qAB, nAB, qBC, nBC)
		}
		if q, n := f.QuantityDueIn(propT0.Add(-24*time.Hour), propT0.Add(24*time.Hour)); q != f.TotalQuantity() || n != len(f.Buckets()) {
			t.Fatalf("the whole range holds %d/%d, want %d/%d", q, n, f.TotalQuantity(), len(f.Buckets()))
		}
	})
}
