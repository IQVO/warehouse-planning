package repocontract

import (
	"testing"

	"github.com/claudioed/warehouse-planning/internal/domain/labourplan"
)

// scheduledShiftPlanCases pin what a labour plan keeps of the scheduled shift
// it names (docs/adr/0029): the id and the window source read back as stored,
// naming another shift or none is a revision that is stored too, and a plan
// that names none reads back with neither (never an empty string that was
// stored as one).
var scheduledShiftPlanCases = []named{
	{"a plan that names a scheduled shift reads back with it and its window source", func(t *testing.T, fx Fixture) {
		spec := planSpec(siteA, shift1, pathP, 1)
		spec.ScheduledShiftID, spec.WindowSource = "0194f3c2-7b1a-7c3e-8a5d-1234567890ab", labourplan.WindowFromScheduledShift
		p, _, err := labourplan.New(spec, T0)
		noErr(t, err)
		noErr(t, fx.Plans.Save(ctx, p))
		got, found, err := fx.Plans.Get(ctx, siteA, shift1, pathP)
		noErr(t, err)
		eq(t, "found", found, true)
		eq(t, "scheduled_shift_id", got.Spec().ScheduledShiftID, "0194f3c2-7b1a-7c3e-8a5d-1234567890ab")
		eq(t, "window_source", got.Spec().WindowSource, labourplan.WindowFromScheduledShift)
	}},
	{"a plan that names none reads back with none", func(t *testing.T, fx Fixture) {
		savePlans(t, fx, siteA, shift1, pathP)
		got, _, err := fx.Plans.Get(ctx, siteA, shift1, pathP)
		noErr(t, err)
		eq(t, "scheduled_shift_id", got.Spec().ScheduledShiftID, "")
		eq(t, "window_source", got.Spec().WindowSource, labourplan.WindowSource(""))
	}},
	{"naming another shift, then none, is stored by each revision", func(t *testing.T, fx Fixture) {
		first := planSpec(siteA, shift1, pathP, 1)
		first.ScheduledShiftID, first.WindowSource = "shift-A", labourplan.WindowFromScheduledShift
		p, _, err := labourplan.New(first, T0)
		noErr(t, err)
		noErr(t, fx.Plans.Save(ctx, p))

		second := first
		second.ScheduledShiftID, second.WindowSource = "shift-B", labourplan.WindowFromCaller
		_, changed, err := p.Revise(second, T0)
		noErr(t, err)
		eq(t, "naming another shift changes the plan", changed, true)
		noErr(t, fx.Plans.Save(ctx, p))
		got := mustGet(t, fx, plans, 0)
		eq(t, "second id", got.Spec().ScheduledShiftID, "shift-B")
		eq(t, "second source", got.Spec().WindowSource, labourplan.WindowFromCaller)

		third := second
		third.ScheduledShiftID, third.WindowSource = "", ""
		_, changed, err = p.Revise(third, T0)
		noErr(t, err)
		eq(t, "naming none changes the plan", changed, true)
		noErr(t, fx.Plans.Save(ctx, p))
		got = mustGet(t, fx, plans, 0)
		eq(t, "third id", got.Spec().ScheduledShiftID, "")
		eq(t, "third source", got.Spec().WindowSource, labourplan.WindowSource(""))
		eq(t, "version", got.Version(), int64(3))
	}},
	{"the scheduled shift id is compared byte for byte", func(t *testing.T, fx Fixture) {
		a := planSpec(siteA, shift1, pathP, 1)
		a.ScheduledShiftID, a.WindowSource = "Shift-a", labourplan.WindowFromCaller
		b := planSpec(siteA, shift1, pathQ, 1)
		b.ScheduledShiftID, b.WindowSource = "shift-a", labourplan.WindowFromCaller
		for _, s := range []labourplan.Spec{a, b} {
			p, _, err := labourplan.New(s, T0)
			noErr(t, err)
			noErr(t, fx.Plans.Save(ctx, p))
		}
		gotA, _, _ := fx.Plans.Get(ctx, siteA, shift1, pathP)
		gotB, _, _ := fx.Plans.Get(ctx, siteA, shift1, pathQ)
		eq(t, "first", gotA.Spec().ScheduledShiftID, "Shift-a")
		eq(t, "second", gotB.Spec().ScheduledShiftID, "shift-a")
	}},
}
