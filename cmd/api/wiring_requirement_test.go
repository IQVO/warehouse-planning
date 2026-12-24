package main

import (
	"testing"

	inboundhttp "github.com/claudioed/warehouse-planning/internal/adapters/inbound/http"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/telemetry"
)

// The commit use case gets the copy of the scheduled shifts the consumer feeds
// (without it every plan naming a shift would be refused "unknown" in
// production while every unit test stays green) and the disagreement counter
// (without it a caller's overriding window is never counted).
func TestWireRequirementSide_TheLabourPlanCommitReadsTheCopyAndCountsDisagreements(t *testing.T) {
	shifts := memory.NewScheduledShiftRepo()
	metrics, err := telemetry.NewScheduledShiftMetrics()
	if err != nil {
		t.Fatal(err)
	}
	s := &inboundhttp.Server{}
	wireRequirementSide(s, adapters{scheduledShifts: shifts, shiftMetrics: metrics}, nil)
	if s.CommitLabourPlan == nil || s.CommitLabourPlan.ScheduledShifts != shifts {
		t.Fatalf("CommitLabourPlan.ScheduledShifts = %v, want the scheduled shift copy the consumer feeds", s.CommitLabourPlan)
	}
	if s.CommitLabourPlan.Metrics == nil {
		t.Fatal("CommitLabourPlan.Metrics is nil: a window disagreement would never be counted")
	}
}
