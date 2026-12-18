package laborstandard

import (
	"math/rand"
	"strconv"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var propEpoch = time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)

func propCandidates(t *rapid.T) []Standard {
	n := rapid.IntRange(0, 8).Draw(t, "n")
	out := make([]Standard, 0, n)
	for i := range n {
		s, err := New(Params{
			StandardID:      "std-" + strconv.Itoa(rapid.IntRange(0, 5).Draw(t, "id")) + "-" + strconv.Itoa(i),
			TaskType:        rapid.SampledFrom([]string{"PICK", "PACK"}).Draw(t, "task"),
			HandlingUnit:    rapid.SampledFrom([]HandlingUnit{HandlingUnitNone, HandlingUnitNone, HandlingUnitEach, HandlingUnitCase}).Draw(t, "hu"),
			SiteCode:        rapid.SampledFrom([]string{"", "S1", "S2"}).Draw(t, "site"),
			ExpectedSeconds: int64(rapid.IntRange(1, 90).Draw(t, "secs")),
			EffectiveFrom:   propEpoch.Add(time.Duration(rapid.IntRange(0, 4).Draw(t, "eff")) * 24 * time.Hour),
			AsOf:            propEpoch.Add(time.Duration(rapid.IntRange(1, 4).Draw(t, "asOf")) * time.Hour),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		out = append(out, s)
	}
	return out
}

// propRank is the precedence the ADR states, as a tuple: site-scoped first, then the latest effective
// start, then the latest as-of, then the greatest id.
func propBetter(a, b Standard) bool {
	if a.SiteScoped() != b.SiteScoped() {
		return a.SiteScoped()
	}
	if !a.EffectiveFrom().Equal(b.EffectiveFrom()) {
		return a.EffectiveFrom().After(b.EffectiveFrom())
	}
	if !a.AsOf().Equal(b.AsOf()) {
		return a.AsOf().After(b.AsOf())
	}
	return a.ID() > b.ID()
}

func propApplicable(cands []Standard, site, task string, window time.Time) []Standard {
	var out []Standard
	for _, c := range cands {
		if c.TaskType() == task && c.HandlingUnit() == HandlingUnitNone && (c.SiteCode() == site || c.SiteCode() == "") && !c.EffectiveFrom().After(window) {
			out = append(out, c)
		}
	}
	return out
}

// TestResolveProp: Resolve returns an applicable standard that no other applicable one outranks,
// reports none exactly when none applies, and does not depend on the order of the candidates.
func TestResolveProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cands := propCandidates(t)
		site := rapid.SampledFrom([]string{"S1", "S2", "S3"}).Draw(t, "planSite")
		task := rapid.SampledFrom([]string{"PICK", "PACK", "SLAM"}).Draw(t, "planTask")
		window := propEpoch.Add(time.Duration(rapid.IntRange(0, 5).Draw(t, "window")) * 24 * time.Hour)

		applicable := propApplicable(cands, site, task, window)
		got, found := Resolve(cands, site, task, window)
		if found != (len(applicable) > 0) {
			t.Fatalf("found=%v with %d applicable standards", found, len(applicable))
		}
		if !found {
			return
		}
		for _, c := range applicable {
			if c.ID() != got.ID() && propBetter(c, got) {
				t.Fatalf("%s outranks the resolved %s", c.ID(), got.ID())
			}
		}
		shuffled := append([]Standard(nil), cands...)
		rand.New(rand.NewSource(rapid.Int64().Draw(t, "seed"))).Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		if again, ok := Resolve(shuffled, site, task, window); !ok || again.ID() != got.ID() {
			t.Fatalf("a reordered candidate list resolved %q, want %q", again.ID(), got.ID())
		}
	})
}

// TestNewValidationProp: a standard is built exactly when its required fields are present, its seconds
// are positive, its travel component is not negative and its handling unit is known.
func TestNewValidationProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := Params{
			StandardID:      rapid.SampledFrom([]string{"", "s"}).Draw(t, "id"),
			TaskType:        rapid.SampledFrom([]string{"", "PICK"}).Draw(t, "task"),
			HandlingUnit:    rapid.SampledFrom([]HandlingUnit{HandlingUnitNone, HandlingUnitEach, HandlingUnitCase, HandlingUnitPallet, "BOX"}).Draw(t, "hu"),
			ExpectedSeconds: int64(rapid.IntRange(-2, 5).Draw(t, "secs")),
			EffectiveFrom:   rapid.SampledFrom([]time.Time{{}, propEpoch}).Draw(t, "eff"),
			AsOf:            rapid.SampledFrom([]time.Time{{}, propEpoch}).Draw(t, "asOf"),
		}
		if rapid.Bool().Draw(t, "hasTravel") {
			travel := int64(rapid.IntRange(-2, 5).Draw(t, "travel"))
			p.TravelComponentSeconds = &travel
		}
		_, err := New(p)
		known := p.HandlingUnit != "BOX"
		valid := p.StandardID != "" && p.TaskType != "" && !p.EffectiveFrom.IsZero() && !p.AsOf.IsZero() && p.ExpectedSeconds > 0 &&
			(p.TravelComponentSeconds == nil || *p.TravelComponentSeconds >= 0) && known
		if (err == nil) != valid {
			t.Fatalf("New(%+v) = %v, valid=%v", p, err, valid)
		}
	})
}
