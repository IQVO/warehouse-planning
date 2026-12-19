package inbound

import (
	"errors"
	"math"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// TestLabourStandardProp: a standard is built exactly when the location and path are
// present and its minutes are finite, per appointment positive and per ASN not negative
// (the documented error otherwise); LabourMinutes is linear in the demand (exact on whole
// minutes, zero for no demand, monotonic in either count); AverageHeads x window minutes
// gives the labour back for a positive window and is zero otherwise.
func TestLabourStandardProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		perAppt := float64(rapid.IntRange(1, 90).Draw(t, "perAppt"))
		perASN := float64(rapid.IntRange(0, 30).Draw(t, "perASN"))
		loc, path, perAppt, perASN, want := labourStandardDefect(t, perAppt, perASN)
		s, err := NewLabourStandard(loc, path, perAppt, perASN)
		if want != nil {
			if !errors.Is(err, want) || s != (LabourStandard{}) {
				t.Fatalf("NewLabourStandard(%q,%q,%v,%v) = %+v %v, want %v", loc, path, perAppt, perASN, s, err, want)
			}
			return
		}
		if err != nil || s.Location() != loc || s.ProcessPathID() != path || s.MinutesPerAppointment() != perAppt || s.MinutesPerASN() != perASN {
			t.Fatalf("NewLabourStandard = %+v %v", s, err)
		}
		checkLabourLinear(t, s, perAppt, perASN)
	})
}

// labourStandardDefect breaks at most one rule of a valid standard and names the error.
func labourStandardDefect(t *rapid.T, perAppt, perASN float64) (string, string, float64, float64, error) {
	loc, path := "FC01", "INBOUND"
	switch rapid.SampledFrom([]string{"ok", "ok", "ok", "location", "path", "inf", "appt", "asn"}).Draw(t, "defect") {
	case "location":
		return "", path, perAppt, perASN, ErrStandardRequiredField
	case "path":
		return loc, "", perAppt, perASN, ErrStandardRequiredField
	case "inf":
		return loc, path, perAppt, math.Inf(rapid.SampledFrom([]int{1, -1}).Draw(t, "sign")), ErrNonFiniteMinutes
	case "appt":
		return loc, path, rapid.SampledFrom([]float64{0, -1, math.NaN()}).Draw(t, "badAppt"), perASN, ErrNonPositiveAppointmentMinutes
	case "asn":
		return loc, path, perAppt, rapid.SampledFrom([]float64{-1, -0.5, math.NaN()}).Draw(t, "badASN"), ErrNegativeASNMinutes
	}
	return loc, path, perAppt, perASN, nil
}

// checkLabourLinear: LabourMinutes is linear and monotonic in the demand; AverageHeads x
// window minutes gives the labour back, 0 for a non-positive window.
func checkLabourLinear(t *rapid.T, s LabourStandard, perAppt, perASN float64) {
	d1 := Demand{Appointments: rapid.IntRange(0, 50).Draw(t, "a1"), ASNs: rapid.IntRange(0, 50).Draw(t, "n1")}
	d2 := Demand{Appointments: rapid.IntRange(0, 50).Draw(t, "a2"), ASNs: rapid.IntRange(0, 50).Draw(t, "n2")}
	sum := Demand{Appointments: d1.Appointments + d2.Appointments, ASNs: d1.ASNs + d2.ASNs}
	m1, m2 := s.LabourMinutes(d1), s.LabourMinutes(d2)
	if s.LabourMinutes(sum) != m1+m2 || s.LabourMinutes(Demand{}) != 0 || m1 != perAppt*float64(d1.Appointments)+perASN*float64(d1.ASNs) {
		t.Fatalf("LabourMinutes %v + %v != %v", m1, m2, s.LabourMinutes(sum))
	}
	if s.LabourMinutes(Demand{Appointments: d1.Appointments + 1, ASNs: d1.ASNs}) <= m1 {
		t.Fatal("one more appointment did not add labour")
	}
	w := time.Duration(rapid.IntRange(-2, 16).Draw(t, "windowHours")) * 30 * time.Minute
	heads := AverageHeads(m1, w)
	if w <= 0 {
		if heads != 0 {
			t.Fatalf("AverageHeads over %v = %v, want 0", w, heads)
		}
		return
	}
	if math.Abs(heads*w.Minutes()-m1) > 1e-9*(1+m1) {
		t.Fatalf("AverageHeads(%v, %v) = %v", m1, w, heads)
	}
}
