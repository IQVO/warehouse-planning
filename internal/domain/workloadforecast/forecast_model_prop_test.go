package workloadforecast

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// forecastModel is the oracle for one WorkloadForecast: the buckets as (CPT hour offset,
// quantity) pairs in receipt order, the receipt time of the current buckets and the
// version (+1 per receipt that changed the list).
type forecastModel struct {
	buckets    [][2]int64
	receivedAt time.Time
	version    int64
}

func (m forecastModel) total() int64 {
	var sum int64
	for _, b := range m.buckets {
		sum += b[1]
	}
	return sum
}

func modelCPT(offset int64) time.Time { return propT0.Add(time.Duration(offset) * time.Hour) }

// asBuckets renders the model's pairs; zone puts every CPT in another location (the same
// instant), which must compare equal to the stored one.
func asBuckets(pairs [][2]int64, zone *time.Location) []Bucket {
	out := make([]Bucket, len(pairs))
	for i, p := range pairs {
		out[i] = Bucket{CPT: modelCPT(p[0]).In(zone), Quantity: p[1]}
	}
	return out
}

var forecastZones = []*time.Location{time.UTC, time.FixedZone("BRT", -3*3600), time.FixedZone("CET", 3600)}

var forecastPaths = []string{"PICK", "pick", " Pick", "PICK\t"}

type forecastModelHarness struct {
	f    *Forecast
	m    forecastModel
	tick int
	cov  *modelCoverage
}

func (h *forecastModelHarness) at() time.Time {
	h.tick++
	return propT0.Add(time.Duration(h.tick) * time.Minute)
}

func drawPairs(t *rapid.T) [][2]int64 {
	n := rapid.IntRange(1, 4).Draw(t, "n")
	out := make([][2]int64, n)
	for i := range out {
		out[i] = [2]int64{int64(rapid.IntRange(0, 6).Draw(t, "cpt")), int64(rapid.SampledFrom([]int{0, 1, 7, 500}).Draw(t, "qty"))}
	}
	return out
}

// nextPairs is the next receipt's list: the stored one again, the stored one reordered
// (a different list: order counts), one quantity nudged, or a fresh draw.
func (h *forecastModelHarness) nextPairs(t *rapid.T) [][2]int64 {
	next := slices.Clone(h.m.buckets)
	switch rapid.SampledFrom([]string{"same", "reversed", "nudged", "fresh"}).Draw(t, "next") {
	case "same":
	case "reversed":
		slices.Reverse(next)
	case "nudged":
		i := rapid.IntRange(0, len(next)-1).Draw(t, "i")
		next[i][1]++
	default:
		next = drawPairs(t)
	}
	return next
}

func samePairs(a, b [][2]int64) bool { return slices.Equal(a, b) }

func (h *forecastModelHarness) receive(t *rapid.T) {
	next := h.nextPairs(t)
	at := h.at()
	ev, changed, err := h.f.Receive("S1", rapid.SampledFrom(forecastPaths).Draw(t, "path"), asBuckets(next, rapid.SampledFrom(forecastZones).Draw(t, "zone")), at)
	if err != nil {
		t.Fatalf("Receive(%v): %v", next, err)
	}
	if samePairs(next, h.m.buckets) {
		if changed || ev != (Received{}) {
			t.Fatalf("an equal receipt changed=%v raised %+v", changed, ev)
		}
		h.cov.mark("unchanged")
		return
	}
	h.m = forecastModel{buckets: next, receivedAt: at, version: h.m.version + 1}
	want := Received{SiteID: "S1", PathID: "PICK", TotalQuantity: h.m.total(), BucketCount: len(next), ReceivedAt: at, Version: h.m.version}
	if !changed || ev != want || ev.AggregateID() != "S1/PICK" {
		t.Fatalf("Receive = changed %v %+v, model %+v", changed, ev, want)
	}
	h.cov.mark("changed")
}

// refuse is the illegal command: exactly one defect, the documented error, changed=false,
// no event, and (checked by the invariant) nothing changed.
func (h *forecastModelHarness) refuse(t *rapid.T) {
	site, path, buckets, at := "S1", "PICK", asBuckets(drawPairs(t), time.UTC), h.at()
	kind := rapid.SampledFrom([]string{"other-site", "other-path", "blank-site", "blank-path", "zero-time", "no-buckets", "empty-buckets", "missing-cpt", "negative-qty"}).Draw(t, "defect")
	var want error
	switch kind {
	case "other-site":
		site, want = "S2", ErrIdentityMismatch
	case "other-path":
		path, want = "PACK", ErrIdentityMismatch
	case "blank-site":
		site, want = "", ErrRequiredField
	case "blank-path":
		path, want = rapid.SampledFrom([]string{"", " ", "\t"}).Draw(t, "blank"), ErrRequiredField
	case "zero-time":
		at, want = time.Time{}, ErrRequiredField
	case "no-buckets":
		buckets, want = nil, ErrNoBuckets
	case "empty-buckets":
		buckets, want = []Bucket{}, ErrNoBuckets
	case "missing-cpt":
		buckets[rapid.IntRange(0, len(buckets)-1).Draw(t, "i")].CPT, want = time.Time{}, ErrMissingCPT
	default:
		buckets[rapid.IntRange(0, len(buckets)-1).Draw(t, "i")].Quantity, want = -1, ErrNegativeQuantity
	}
	ev, changed, err := h.f.Receive(site, path, buckets, at)
	if !errors.Is(err, want) || changed || ev != (Received{}) {
		t.Fatalf("Receive(%s) = changed %v %+v %v, want %v", kind, changed, ev, err, want)
	}
	h.cov.mark("refused-" + kind)
}

func (h *forecastModelHarness) check(t *rapid.T) {
	f, m := h.f, h.m
	got := f.Buckets()
	if len(got) != len(m.buckets) || f.Version() != m.version || !f.ReceivedAt().Equal(m.receivedAt) || f.SiteID() != "S1" || f.PathID() != "PICK" {
		t.Fatalf("forecast %s/%s v%d at %v %v, model v%d at %v %v", f.SiteID(), f.PathID(), f.Version(), f.ReceivedAt(), got, m.version, m.receivedAt, m.buckets)
	}
	for i, b := range got {
		if !b.CPT.Equal(modelCPT(m.buckets[i][0])) || b.Quantity != m.buckets[i][1] {
			t.Fatalf("bucket %d = %v, model %v", i, b, m.buckets[i])
		}
	}
	if f.TotalQuantity() != m.total() {
		t.Fatalf("TotalQuantity %d, model %d", f.TotalQuantity(), m.total())
	}
	if q, n := f.QuantityDueIn(modelCPT(0), modelCPT(7)); q != m.total() || n != len(m.buckets) {
		t.Fatalf("QuantityDueIn(all) = %d/%d, model %d/%d", q, n, m.total(), len(m.buckets))
	}
	got[0].Quantity += 99
	if f.Buckets()[0].Quantity == got[0].Quantity {
		t.Fatal("Buckets() exposes the forecast's own slice")
	}
	checkForecastRehydrate(t, f)
}

// checkForecastRehydrate: Restore(Snapshot(x)) == x; a stored version below 1 is refused.
func checkForecastRehydrate(t *rapid.T, f *Forecast) {
	back, err := Rehydrate(f.SiteID(), f.PathID(), f.Buckets(), f.ReceivedAt(), f.Version())
	if err != nil || back.SiteID() != f.SiteID() || back.PathID() != f.PathID() || !reflect.DeepEqual(back.Buckets(), f.Buckets()) ||
		!back.ReceivedAt().Equal(f.ReceivedAt()) || back.Version() != f.Version() {
		t.Fatalf("Rehydrate round trip = %+v %v", back, err)
	}
	if _, err := Rehydrate(f.SiteID(), f.PathID(), f.Buckets(), f.ReceivedAt(), 0); !errors.Is(err, ErrInvalidVersion) {
		t.Fatalf("Rehydrate at version 0: %v, want ErrInvalidVersion", err)
	}
}

func (h *forecastModelHarness) state() string {
	if h.m.version == 1 {
		return "FIRST"
	}
	return "REPLACED"
}

func runForecastModel(t *rapid.T, cov *modelCoverage) {
	first := drawPairs(t)
	f, ev, err := New("S1", rapid.SampledFrom(forecastPaths).Draw(t, "path"), asBuckets(first, time.UTC), propT0)
	m := forecastModel{buckets: first, receivedAt: propT0, version: 1}
	want := Received{SiteID: "S1", PathID: "PICK", TotalQuantity: m.total(), BucketCount: len(first), ReceivedAt: propT0, Version: 1}
	if err != nil || ev != want {
		t.Fatalf("New = %+v %v, model %+v", ev, err, want)
	}
	h := &forecastModelHarness{f: f, m: m, cov: cov}
	cov.repeat(t, map[string]func(*rapid.T){"receive": h.receive, "refuse": h.refuse}, h.check, h.state)
}

// TestForecastReceiveModelProp: any sequence of receipts (the stored list again in any
// zone and path spelling, reordered, nudged, fresh, or with exactly one defect) keeps the
// model's buckets, receipt time and version: only a changed list bumps the version and
// raises the full WorkloadForecastReceived the model predicts; each defect is refused with
// its documented error and changes nothing; every reached state survives Rehydrate.
func TestForecastReceiveModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runForecastModel(t, nil) })
}

func TestForecastReceiveModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runForecastModel(t, cov) })
	cov.require(t, "REPLACED", "changed", "unchanged", "refused-other-site", "refused-other-path", "refused-blank-site",
		"refused-blank-path", "refused-zero-time", "refused-no-buckets", "refused-empty-buckets", "refused-missing-cpt",
		"refused-negative-qty")
}
