package observed

import (
	"testing"
	"time"

	"pgregory.net/rapid"
)

var propT0 = time.Date(2026, 10, 5, 8, 0, 0, 0, time.UTC)

func propCompletions(t *rapid.T) []Completion {
	n := rapid.IntRange(0, 10).Draw(t, "n")
	out := make([]Completion, 0, n)
	for range n {
		p := CompletionParams{
			Location: "S1", ProcessType: " pick ",
			At: propT0.Add(time.Duration(rapid.IntRange(0, 600).Draw(t, "sec")) * time.Second),
		}
		if rapid.Bool().Draw(t, "hasDuration") {
			d := int64(rapid.IntRange(0, 120).Draw(t, "dur"))
			p.DurationSeconds = &d
		}
		c, err := NewCompletion(p)
		if err != nil {
			t.Fatalf("NewCompletion: %v", err)
		}
		out = append(out, c)
	}
	return out
}

// TestSumPartitionProp: Sum counts the completions whose MINUTE bucket is in [start, end), so adjacent
// windows partition tasks, task durations and duration counts; AsOf is the newest completion overall.
func TestSumPartitionProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cs := propCompletions(t)
		a := propT0.Add(time.Duration(rapid.IntRange(-1, 4).Draw(t, "a")) * time.Minute)
		b := a.Add(time.Duration(rapid.IntRange(0, 4).Draw(t, "b")) * time.Minute)
		c := b.Add(time.Duration(rapid.IntRange(0, 4).Draw(t, "c")) * time.Minute)
		whole, left, right := Sum(cs, a, c), Sum(cs, a, b), Sum(cs, b, c)
		if whole.Tasks != left.Tasks+right.Tasks || whole.DurationSeconds != left.DurationSeconds+right.DurationSeconds ||
			whole.TasksWithDuration != left.TasksWithDuration+right.TasksWithDuration {
			t.Fatalf("whole %+v, halves %+v and %+v", whole, left, right)
		}
		var newest time.Time
		for _, x := range cs {
			if x.At().After(newest) {
				newest = x.At()
			}
		}
		if !whole.AsOf.Equal(newest) || !left.AsOf.Equal(newest) {
			t.Fatalf("AsOf %v, want the newest %v", whole.AsOf, newest)
		}
		if whole.HasData() != (whole.Tasks > 0) {
			t.Fatal("HasData disagrees with Tasks")
		}
	})
}

func propCheckNotComparable(t *rapid.T, v Variance) {
	if v.Reason == "" || v.ObservedOrders != nil || v.VarianceOrders != nil || v.VariancePercent != nil {
		t.Fatalf("a non-comparable variance carries figures or no reason: %+v", v)
	}
}

// TestCompareProp: with a sane positive factor the variance is observed minus planned, its percentage
// is relative to the plan (absent for an empty plan), and without data or a factor it is not comparable.
func TestCompareProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		tasks := int64(rapid.IntRange(0, 5000).Draw(t, "tasks"))
		planned := float64(rapid.IntRange(0, 5000).Draw(t, "planned"))
		window := time.Duration(rapid.IntRange(1, 12).Draw(t, "hours")) * time.Hour
		factor := float64(rapid.IntRange(1, 40).Draw(t, "factor")) / 4
		hasFactor := rapid.Bool().Draw(t, "hasFactor")
		var f *float64
		if hasFactor {
			f = &factor
		}
		v, err := Compare(planned, window, Throughput{Tasks: tasks}, f)
		if err != nil {
			t.Fatalf("Compare: %v", err)
		}
		if v.Comparable != (tasks > 0 && hasFactor) || v.HasData != (tasks > 0) {
			t.Fatalf("Comparable=%v HasData=%v for tasks=%d factor=%v", v.Comparable, v.HasData, tasks, hasFactor)
		}
		if !v.Comparable {
			propCheckNotComparable(t, v)
			return
		}
		if *v.ObservedOrders != float64(tasks)/factor || *v.VarianceOrders != *v.ObservedOrders-planned {
			t.Fatalf("variance %+v for tasks=%d planned=%v factor=%v", v, tasks, planned, factor)
		}
		if (planned > 0) != (v.VariancePercent != nil) || (v.VariancePercent != nil && *v.VariancePercent != *v.VarianceOrders/planned*100) {
			t.Fatalf("percent %v for planned %v", v.VariancePercent, planned)
		}
	})
}
