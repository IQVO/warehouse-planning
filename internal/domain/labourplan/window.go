package labourplan

import (
	"errors"
	"math"
	"time"
)

// WindowSource says where a plan's shift window (shift_start and hours) came
// from when the plan names a scheduled shift (docs/adr/0029). A plan that does
// not name one has no source: its window is the caller's, as it always was.
type WindowSource string

const (
	// WindowFromCaller: the caller supplied shift_start or hours (or both) and
	// the caller wins, whatever the scheduled shift says.
	WindowFromCaller WindowSource = "caller"
	// WindowFromScheduledShift: the caller omitted both and the window is the
	// scheduled shift's, as workforce-scheduling published it.
	WindowFromScheduledShift WindowSource = "scheduled-shift"
	// WindowFromEventTime is the consumer-side source (never stored on a
	// plan): the labor consumer's window is the event's time when no scheduled
	// shift is known for the plan (docs/adr/0001 and 0029).
	WindowFromEventTime WindowSource = "event-time"
)

var (
	// ErrUnknownWindowSource is returned for a window source other than
	// caller and scheduled-shift on a plan that names a scheduled shift, or
	// for a window source on a plan that names none.
	ErrUnknownWindowSource = errors.New("labourplan: a plan that names a scheduled shift has a window source of caller or scheduled-shift, and one that names none has no window source")

	// ErrWindowUnrepresentable is returned when the scheduled shift's window
	// cannot be held exactly by hours (a float64): no double reaches the
	// shift's end to the nanosecond from its start, so the plan would plan
	// over a window the shift does not have.
	ErrWindowUnrepresentable = errors.New("labourplan: the scheduled shift's window is not a number of hours this plan can hold exactly")
)

// WindowHours is the hours of the window [start, end): the real elapsed time,
// so a night shift over a daylight saving change is 7 or 9 hours, not the
// nominal 8. The one reading of hours every other part of a plan uses is
// ShiftEnd (start + hours, truncated to the nanosecond), so the hours it
// returns are the double that reaches the window's END EXACTLY: the plain
// quotient elapsed/hour when that does, else its neighbour one unit in the last
// place up or down (8h10m is not a double: 8.166666666666666 would stop one
// nanosecond short, so the answer is 8.166666666666668). Nothing is rounded to a
// coarser grain and nothing is truncated: when no one of the three doubles
// reaches the end (a window so long that a double has fewer digits than its
// nanoseconds) it returns ErrWindowUnrepresentable and the plan is refused.
func WindowHours(start, end time.Time) (float64, error) {
	d := end.Sub(start)
	if d <= 0 {
		return 0, ErrInvalidHours
	}
	quotient := float64(d) / float64(time.Hour)
	for _, hours := range []float64{quotient, math.Nextafter(quotient, math.Inf(1)), math.Nextafter(quotient, math.Inf(-1))} {
		if SameHours(start, end, hours) {
			return hours, nil
		}
	}
	return 0, ErrWindowUnrepresentable
}

// SameHours reports whether hours spans the window [start, end): the same
// reading of hours as WindowHours (ShiftEnd), so the caller's hours "agree"
// with the shift exactly when they reach its end.
func SameHours(start, end time.Time, hours float64) bool {
	return ShiftEnd(start, hours).Equal(end)
}

func (w WindowSource) valid() bool { return w == WindowFromCaller || w == WindowFromScheduledShift }
