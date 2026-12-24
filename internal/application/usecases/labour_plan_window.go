package usecases

import (
	"context"
	"time"

	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/domain/labourplan"
)

// shiftWindow is the shift window a labour plan commit stores: the start, the
// hours, where they came from (empty when the plan names no scheduled shift)
// and whether a value the caller sent disagreed with the scheduled shift.
type shiftWindow struct {
	start     *time.Time
	hours     float64
	source    labourplan.WindowSource
	disagreed bool
}

// window resolves the window of a commit (docs/adr/0029 decisions 3 to 5). A
// plan that names no scheduled shift keeps the caller's window exactly as it
// always was. One that names a shift needs the copy to know it and not to have
// it cancelled; then an omitted shift_start and an omitted hours are the
// shift's, and a value the caller sent wins even when the shift says otherwise
// (the source is then "caller" and the disagreement is reported).
func (uc *CommitLabourPlan) window(ctx context.Context, cmd CommitLabourPlanCommand) (shiftWindow, error) {
	win := shiftWindow{start: cmd.ShiftStart}
	if cmd.Hours != nil {
		win.hours = *cmd.Hours
	}
	if cmd.ScheduledShiftID == "" {
		return win, nil
	}
	start, end, err := uc.scheduledWindow(ctx, cmd.SiteID, cmd.ScheduledShiftID)
	if err != nil {
		return shiftWindow{}, err
	}
	win.source = labourplan.WindowFromScheduledShift
	if cmd.ShiftStart != nil {
		win.source = labourplan.WindowFromCaller
		win.disagreed = !cmd.ShiftStart.Equal(start)
	} else {
		win.start = &start
	}
	if cmd.Hours != nil {
		win.source = labourplan.WindowFromCaller
		win.disagreed = win.disagreed || !labourplan.SameHours(start, end, *cmd.Hours)
		return win, nil
	}
	hours, err := labourplan.WindowHours(start, end)
	if err != nil {
		return shiftWindow{}, err
	}
	win.hours = hours
	return win, nil
}

// scheduledWindow reads the window of one scheduled shift of the plan's site
// from the copy: ErrScheduledShiftUnknown when the copy has never heard of it
// (or none is wired), ErrScheduledShiftSiteMismatch when it belongs to another
// site, ErrScheduledShiftCancelled when its latest state is a cancel. The shift
// code is NOT compared with the plan's legacy shift_id: the new key is
// independent of the legacy one, which keeps its meaning (docs/adr/0029).
func (uc *CommitLabourPlan) scheduledWindow(ctx context.Context, siteID, id string) (start, end time.Time, err error) {
	if uc.ScheduledShifts == nil {
		return time.Time{}, time.Time{}, ErrScheduledShiftUnknown
	}
	shift, found, err := uc.ScheduledShifts.Get(ctx, id)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	if !found {
		return time.Time{}, time.Time{}, ErrScheduledShiftUnknown
	}
	if shift.Site() != siteID {
		return time.Time{}, time.Time{}, ErrScheduledShiftSiteMismatch
	}
	start, end, ok := shift.Window()
	if !ok {
		return time.Time{}, time.Time{}, ErrScheduledShiftCancelled
	}
	return start, end, nil
}

// ScheduledShiftWindow answers, for one (site, shift, path) labour plan, the
// window of the scheduled shift the plan names, from the local copy: the one
// reading the labor consumer prefers to the time of the event
// (docs/adr/0029 decision 6).
type ScheduledShiftWindow struct {
	Plans  ports.LabourPlanRepository
	Shifts ports.ScheduledShiftRepository
}

// For returns the window [start, end) when a labour plan exists for the key
// and names a scheduled shift: the plan's OWN window when its caller typed it
// (the caller wins everywhere), else the shift's, when the copy holds that shift
// of the plan's site, not cancelled. found is false otherwise (no plan, no
// scheduled shift named, unknown, of another site or cancelled: the caller
// falls back to the event time, as before). The path id is taken in its
// canonical form.
func (uc *ScheduledShiftWindow) For(ctx context.Context, siteID, shiftID, pathID string) (start, end time.Time, found bool, err error) {
	if uc == nil || uc.Plans == nil || uc.Shifts == nil {
		return time.Time{}, time.Time{}, false, nil
	}
	plan, ok, err := uc.Plans.Get(ctx, siteID, shiftID, labourplan.CanonicalPathID(pathID))
	if err != nil || !ok {
		return time.Time{}, time.Time{}, false, err
	}
	spec := plan.Spec()
	id := spec.ScheduledShiftID
	if id == "" {
		return time.Time{}, time.Time{}, false, nil
	}
	if spec.WindowSource == labourplan.WindowFromCaller && spec.ShiftStart != nil {
		return *spec.ShiftStart, labourplan.ShiftEnd(*spec.ShiftStart, spec.Hours), true, nil
	}
	shift, ok, err := uc.Shifts.Get(ctx, id)
	if err != nil || !ok {
		return time.Time{}, time.Time{}, false, err
	}
	if shift.Site() != siteID {
		return time.Time{}, time.Time{}, false, nil
	}
	start, end, hasWindow := shift.Window()
	return start, end, hasWindow, nil
}
