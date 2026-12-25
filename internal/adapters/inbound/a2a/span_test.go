package a2a

import "testing"

// The skill id is client-chosen, so only advertised ids name a span.
func TestSpanSkill_BoundsTheClientChosenID(t *testing.T) {
	for id, want := range map[string]string{
		skillPathCapacity:         skillPathCapacity,
		skillEvaluateCapacityPlan: skillEvaluateCapacityPlan,
		"launch_rocket":           "unknown",
	} {
		if got := spanSkill(id); got != want {
			t.Errorf("spanSkill(%q) = %q, want %q", id, got, want)
		}
	}
}
