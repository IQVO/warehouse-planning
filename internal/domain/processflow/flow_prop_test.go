package processflow

import (
	"errors"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var (
	propT0    = time.Date(2026, 10, 5, 8, 0, 0, 0, time.UTC)
	propTypes = []ProcessType{Pick, Rebin, Pack, Slam, Dispatch, Arrival, Relocate, Replenish}
)

func propStages(t *rapid.T) []Stage {
	n := rapid.IntRange(1, 4).Draw(t, "stages")
	out := make([]Stage, n)
	for i := range out {
		out[i] = Stage{PathID: rapid.SampledFrom([]string{"p1", "p2", "p3"}).Draw(t, "path"), ProcessType: rapid.SampledFrom(propTypes).Draw(t, "type")}
	}
	return out
}

// TestNewFlowValidationProp: a flow is built exactly when the id, the time, at least one
// stage, every stage's path id and a known process type, a known status and a version of
// at least 1 are present, with the documented error otherwise; a built flow keeps the
// stage order, its steps are the stages' types, it is Active exactly when ACTIVE and its
// time is UTC.
func TestNewFlowValidationProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := Params{
			FlowID: "f1", Name: "Flow", Stages: propStages(t),
			Status:  rapid.SampledFrom([]Status{StatusActive, StatusRetired}).Draw(t, "status"),
			Version: int64(rapid.IntRange(1, 9).Draw(t, "version")), UpdatedAt: propT0.In(time.FixedZone("BRT", -3*3600)),
		}
		p, want := flowDefect(t, p)
		f, err := New(p)
		if want != nil {
			if !errors.Is(err, want) || !reflect.DeepEqual(f, Flow{}) {
				t.Fatalf("New(%+v) = %+v %v, want %v", p, f, err, want)
			}
			return
		}
		if err != nil || !flowAsAsked(f, p) {
			t.Fatalf("New(%+v) = %+v %v", p, f, err)
		}
		p.Stages[0].PathID = "mutated"
		if f.Stages()[0].PathID == "mutated" {
			t.Fatal("New keeps the caller's stage slice")
		}
	})
}

// flowDefect breaks at most one rule of p and names the error New must give (nil: valid).
func flowDefect(t *rapid.T, p Params) (Params, error) {
	switch rapid.SampledFrom([]string{"ok", "ok", "id", "time", "no-stages", "stage-path", "stage-type", "status", "version"}).Draw(t, "defect") {
	case "id":
		p.FlowID = ""
		return p, ErrRequiredField
	case "time":
		p.UpdatedAt = time.Time{}
		return p, ErrRequiredField
	case "no-stages":
		p.Stages = nil
		return p, ErrNoStages
	case "stage-path":
		p.Stages[rapid.IntRange(0, len(p.Stages)-1).Draw(t, "i")].PathID = ""
		return p, ErrRequiredField
	case "stage-type":
		p.Stages[rapid.IntRange(0, len(p.Stages)-1).Draw(t, "i")].ProcessType = rapid.SampledFrom([]ProcessType{"", "pick", "STOW"}).Draw(t, "badType")
		return p, ErrUnknownProcessType
	case "status":
		p.Status = rapid.SampledFrom([]Status{"", "active", "DRAFT"}).Draw(t, "badStatus")
		return p, ErrUnknownStatus
	case "version":
		p.Version = int64(-rapid.IntRange(0, 3).Draw(t, "neg"))
		return p, ErrNonPositiveVersion
	}
	return p, nil
}

// flowAsAsked: the flow carries p's identity, stages in order, steps equal to the stage
// types, Active exactly when ACTIVE and the time in UTC.
func flowAsAsked(f Flow, p Params) bool {
	steps := make([]ProcessType, 0, len(p.Stages))
	for _, s := range p.Stages {
		steps = append(steps, s.ProcessType)
	}
	return reflect.DeepEqual(f.Stages(), p.Stages) && reflect.DeepEqual(f.Steps(), steps) && f.Active() == (p.Status == StatusActive) &&
		f.UpdatedAt().Location() == time.UTC && f.UpdatedAt().Equal(p.UpdatedAt) && f.Version() == p.Version && f.ID() == p.FlowID
}

// TestFlowVersionGuardReplayProp: the local copy applies a message only when it
// Supersedes the stored version (0 = unknown), so replaying a flow's messages in any
// order, with redeliveries, stores the highest version; an equal or lower version is a
// no-op.
func TestFlowVersionGuardReplayProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		versions := rapid.SliceOfNDistinct(rapid.IntRange(1, 20), 1, 6, rapid.ID[int]).Draw(t, "versions")
		var msgs []Flow
		top := Flow{}
		for _, v := range versions {
			f, err := New(Params{FlowID: "f1", Stages: propStages(t), Status: rapid.SampledFrom([]Status{StatusActive, StatusRetired}).Draw(t, "status"), Version: int64(v), UpdatedAt: propT0})
			if err != nil {
				t.Fatal(err)
			}
			msgs = append(msgs, f)
			if f.Version() > top.Version() {
				top = f
			}
		}
		rand.New(rand.NewSource(rapid.Int64().Draw(t, "seed"))).Shuffle(len(msgs), func(i, j int) { msgs[i], msgs[j] = msgs[j], msgs[i] })
		msgs = append(msgs, msgs[rapid.IntRange(0, len(msgs)-1).Draw(t, "redeliver")])
		var stored Flow
		var storedVersion int64
		for _, m := range msgs {
			if m.Supersedes(storedVersion) {
				stored, storedVersion = m, m.Version()
			}
		}
		if !reflect.DeepEqual(stored, top) {
			t.Fatalf("stored v%d %+v, highest v%d %+v", stored.Version(), stored, top.Version(), top)
		}
		if top.Supersedes(top.Version()) || !top.Supersedes(top.Version()-1) || !top.Supersedes(0) {
			t.Fatal("Supersedes is not strictly-greater-than on the version")
		}
	})
}
