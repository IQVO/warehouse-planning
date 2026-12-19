package labourplan

import (
	"testing"
	"time"

	"pgregory.net/rapid"
)

// TestDriftRaiseReplayProp: feeding a stream of commitments (redeliveries and changes
// mixed) through the documented rule (compute the drift, raise when ShouldRaise, record
// every drift, zero included) raises exactly when the drift is non-zero and differs from
// the previous commitment's drift; each raised event carries the plan, the commitment,
// committed - planned and the canonical path id.
func TestDriftRaiseReplayProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		planned := rapid.IntRange(0, 5).Draw(t, "planned")
		commitments := rapid.SliceOfN(rapid.IntRange(0, 8), 1, 12).Draw(t, "committed")
		last, hasLast := 0, false
		for i, committed := range commitments {
			d := CompareHeads(planned, committed)
			wantHeads := committed - planned
			// oracle: news is a non-zero drift unlike the previous commitment's
			prevDiffers := i == 0 || commitments[i-1]-planned != wantHeads
			wantRaise := wantHeads != 0 && prevDiffers
			if d.Heads != wantHeads || d.Detected() != (wantHeads != 0) || d.ShouldRaise(last, hasLast) != wantRaise {
				t.Fatalf("commitment %d (%d vs plan %d): %+v raise=%v, want heads %d raise %v", i, committed, planned, d, d.ShouldRaise(last, hasLast), wantHeads, wantRaise)
			}
			if wantRaise {
				at := propAt.Add(time.Duration(i) * time.Minute)
				ev := d.Event("S1", "morning", " pick ", at)
				want := DriftDetected{SiteID: "S1", ShiftID: "morning", PathID: "PICK", PlannedHeads: planned, CommittedHeads: committed, DriftHeads: wantHeads, At: at}
				if ev != want || ev.AggregateID() != "S1/morning/PICK" {
					t.Fatalf("event %+v, want %+v", ev, want)
				}
			}
			last, hasLast = d.Heads, true
		}
	})
}
