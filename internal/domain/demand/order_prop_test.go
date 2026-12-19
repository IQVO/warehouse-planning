package demand

import (
	"errors"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var propT0 = time.Date(2026, 10, 5, 0, 0, 0, 0, time.UTC)

func propHour(t *rapid.T, label string, lo, hi int) time.Time {
	return propT0.Add(time.Duration(rapid.IntRange(lo, hi).Draw(t, label)) * time.Hour)
}

// propWrites draws writes for a few order ids. Within one id every write has its own
// event time, so last-writer-wins has a single answer whatever the arrival order.
func propWrites(t *rapid.T) []Order {
	var out []Order
	for _, id := range []string{"o1", "o2", "o3"}[:rapid.IntRange(1, 3).Draw(t, "ids")] {
		times := rapid.SliceOfNDistinct(rapid.IntRange(0, 40), 1, 4, rapid.ID[int]).Draw(t, "asOf")
		for _, at := range times {
			o, err := NewOrder(OrderParams{
				OrderID: id, Location: "FC01", PromiseAt: propHour(t, "promise", 0, 10),
				ReleasedLines: rapid.IntRange(0, 5).Draw(t, "lines"), AsOf: propT0.Add(time.Duration(at) * time.Minute),
			})
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, o)
		}
	}
	return out
}

// replay applies writes the way the consumer does: an unknown id is stored, a known one
// is replaced only when the write Supersedes it.
func replay(writes []Order) map[string]Order {
	store := map[string]Order{}
	for _, w := range writes {
		if prev, ok := store[w.ID()]; !ok || w.Supersedes(prev) {
			store[w.ID()] = w
		}
	}
	return store
}

// newestPerID is the oracle: for each id, the write with the latest event time.
func newestPerID(writes []Order) map[string]Order {
	out := map[string]Order{}
	for _, w := range writes {
		if prev, ok := out[w.ID()]; !ok || w.AsOf().After(prev.AsOf()) {
			out[w.ID()] = w
		}
	}
	return out
}

// TestOrderReplayLastWriterWinsProp: replaying the writes in any order, with any write
// delivered again, stores for each order exactly its newest write; an older or repeated
// write is a no-op.
func TestOrderReplayLastWriterWinsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		writes := propWrites(t)
		shuffled := append([]Order(nil), writes...)
		rand.New(rand.NewSource(rapid.Int64().Draw(t, "seed"))).Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		again := rapid.IntRange(0, len(writes)-1).Draw(t, "redeliver")
		shuffled = append(shuffled, writes[again])
		got, want := replay(shuffled), newestPerID(writes)
		if len(got) != len(want) {
			t.Fatalf("%d orders stored, oracle %d", len(got), len(want))
		}
		for id, o := range want {
			if got[id] != o {
				t.Fatalf("order %s = %+v, newest write %+v", id, got[id], o)
			}
		}
		if !writes[again].Supersedes(writes[again]) {
			t.Fatal("a write does not supersede an equal-time copy of itself (equal must replace)")
		}
	})
}

// naiveSummary is the oracle: a linear count of the promises in [start, end) and the
// newest event time overall.
func naiveSummary(orders []Order, start, end time.Time) Summary {
	var want Summary
	for _, o := range orders {
		if !o.PromiseAt().Before(start) && o.PromiseAt().Before(end) {
			want.Orders++
			want.ReleasedLines += o.ReleasedLines()
		}
		if o.AsOf().After(want.AsOf) {
			want.AsOf = o.AsOf()
		}
	}
	return want
}

// TestSummarizeOracleProp: Summarize agrees with a naive count over [start, end), adjacent
// windows partition the orders and lines, the result does not depend on the input order,
// and AsOf is the newest event time of any order.
func TestSummarizeOracleProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		orders := make([]Order, 0)
		for _, o := range newestPerID(propWrites(t)) {
			orders = append(orders, o)
		}
		slices.SortFunc(orders, func(x, y Order) int { return strings.Compare(x.ID(), y.ID()) })
		a := propHour(t, "a", -1, 6)
		b := a.Add(time.Duration(rapid.IntRange(0, 4).Draw(t, "ab")) * time.Hour)
		c := b.Add(time.Duration(rapid.IntRange(0, 6).Draw(t, "bc")) * time.Hour)
		want := naiveSummary(orders, a, c)
		got := Summarize(orders, a, c)
		if got != want || got.HasData() != (want.Orders > 0) {
			t.Fatalf("Summarize [%v,%v) = %+v, oracle %+v", a, c, got, want)
		}
		ab, bc := Summarize(orders, a, b), Summarize(orders, b, c)
		if ab.Orders+bc.Orders != got.Orders || ab.ReleasedLines+bc.ReleasedLines != got.ReleasedLines {
			t.Fatalf("[a,b) %+v + [b,c) %+v != [a,c) %+v", ab, bc, got)
		}
		for i, j := 0, len(orders)-1; i < j; i, j = i+1, j-1 {
			orders[i], orders[j] = orders[j], orders[i]
		}
		if Summarize(orders, a, c) != got {
			t.Fatal("Summarize depends on the order of its input")
		}
	})
}

// TestNewOrderValidationProp: an order is built exactly when the id and location are
// present, both instants are set and the line count is not negative, with the documented
// error for the first broken rule; both instants come back in UTC.
func TestNewOrderValidationProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		zone := time.FixedZone("BRT", -3*3600)
		p := OrderParams{OrderID: "o1", Location: "FC01", PromiseAt: propT0.In(zone), ReleasedLines: rapid.IntRange(0, 3).Draw(t, "lines"), AsOf: propT0.Add(time.Minute).In(zone)}
		p, want := orderDefect(t, p)
		o, err := NewOrder(p)
		if want != nil {
			if !errors.Is(err, want) || o != (Order{}) {
				t.Fatalf("NewOrder(%+v) = %+v %v, want %v", p, o, err, want)
			}
			return
		}
		if err != nil || !builtAsAsked(o, p) {
			t.Fatalf("NewOrder(%+v) = %+v %v", p, o, err)
		}
	})
}

// builtAsAsked: the order carries p's fields, both instants in UTC.
func builtAsAsked(o Order, p OrderParams) bool {
	return o.PromiseAt().Location() == time.UTC && o.AsOf().Location() == time.UTC && o.PromiseAt().Equal(p.PromiseAt) &&
		o.AsOf().Equal(p.AsOf) && o.ReleasedLines() == p.ReleasedLines && o.ID() == p.OrderID && o.Location() == p.Location
}

// orderDefect breaks at most one rule of p and names the error NewOrder must give (nil: valid).
func orderDefect(t *rapid.T, p OrderParams) (OrderParams, error) {
	switch rapid.SampledFrom([]string{"ok", "id", "location", "promise", "asof", "lines"}).Draw(t, "defect") {
	case "id":
		p.OrderID = ""
		return p, ErrRequiredField
	case "location":
		p.Location = ""
		return p, ErrRequiredField
	case "promise":
		p.PromiseAt = time.Time{}
		return p, ErrPromiseRequired
	case "asof":
		p.AsOf = time.Time{}
		return p, ErrAsOfRequired
	case "lines":
		p.ReleasedLines = -1 - rapid.IntRange(0, 5).Draw(t, "neg")
		return p, ErrNegativeLines
	}
	return p, nil
}
