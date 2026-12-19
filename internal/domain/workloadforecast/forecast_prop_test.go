package workloadforecast

import (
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
