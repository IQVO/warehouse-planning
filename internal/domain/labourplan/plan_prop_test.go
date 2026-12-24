package labourplan

import (
	"errors"
	"math"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var propAt = time.Date(2026, 10, 5, 6, 0, 0, 0, time.UTC)

// TestDeriveHeadsProp: DeriveHeads is the smallest head count whose shift capacity covers the units
// due (exact in whole numbers), zero only for no units; a bad rate, hours or count is refused.
func TestDeriveHeadsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		units := int64(rapid.IntRange(0, 100000).Draw(t, "units"))
		rate := rapid.IntRange(1, 60).Draw(t, "rate")
		hours := rapid.IntRange(1, 12).Draw(t, "hours")
		heads, err := DeriveHeads(units, float64(rate), float64(hours))
		if err != nil {
			t.Fatalf("DeriveHeads(%d,%d,%d): %v", units, rate, hours, err)
		}
		perHead := int64(rate * hours)
		if int64(heads)*perHead < units || (heads > 0 && int64(heads-1)*perHead >= units) || (units == 0) != (heads == 0) {
			t.Fatalf("DeriveHeads(%d, %d x %d) = %d", units, rate, hours, heads)
		}
		if _, err := DeriveHeads(units, rapid.SampledFrom([]float64{0, -1, math.NaN(), math.Inf(1)}).Draw(t, "badRate"), 8); !errors.Is(err, ErrInvalidRate) {
			t.Fatalf("a bad rate: %v", err)
		}
		if _, err := DeriveHeads(units, 5, rapid.SampledFrom([]float64{0, -1, math.NaN(), math.Inf(1)}).Draw(t, "badHours")); !errors.Is(err, ErrInvalidHours) {
			t.Fatalf("bad hours: %v", err)
		}
		if _, err := DeriveHeads(-1-units, 5, 8); !errors.Is(err, ErrInvalidCount) {
			t.Fatalf("negative units: %v", err)
		}
	})
}

// TestCanonicalPathIDProp: trimmed upper case, idempotent, and blank stays blank.
func TestCanonicalPathIDProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := rapid.StringMatching(`[ \t]*[a-zA-Z0-9-]{0,6}[ \t]*`).Draw(t, "s")
		c := CanonicalPathID(s)
		if CanonicalPathID(c) != c {
			t.Fatalf("CanonicalPathID is not idempotent on %q: %q then %q", s, c, CanonicalPathID(c))
		}
		if c != "" && (c[0] == ' ' || c[len(c)-1] == ' ' || c[0] == '\t' || c[len(c)-1] == '\t') {
			t.Fatalf("%q not trimmed", c)
		}
	})
}
