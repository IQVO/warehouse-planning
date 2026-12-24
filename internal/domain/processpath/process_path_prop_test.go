package processpath

import (
	"errors"
	"reflect"
	"testing"

	"pgregory.net/rapid"
)

// TestProcessPathConstructionProp: both constructors accept exactly a non-empty step list
// (ErrEmptySteps otherwise, with no path), keep the id, name and step order, stamp their
// own source, and neither the caller's slice nor the one Steps hands out can change the
// path afterwards.
func TestProcessPathConstructionProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		steps := rapid.SliceOfN(rapid.SampledFrom([]ProcessType{"PICK", "REBIN", "PACK", "SHIP"}), 0, 5).Draw(t, "steps")
		flow := rapid.Bool().Draw(t, "flow")
		build, source := NewProcessPath, SourceLocal
		if flow {
			build, source = NewFlowProcessPath, SourceFlow
		}
		p, err := build("p1", "Path", steps)
		if len(steps) == 0 {
			if !errors.Is(err, ErrEmptySteps) || !reflect.DeepEqual(p, ProcessPath{}) {
				t.Fatalf("an empty step list = %+v %v, want ErrEmptySteps", p, err)
			}
			return
		}
		want := append([]ProcessType(nil), steps...)
		if err != nil || p.ID() != "p1" || p.Name() != "Path" || p.Source() != source || !reflect.DeepEqual(p.Steps(), want) {
			t.Fatalf("build(%v) = %+v %v", steps, p, err)
		}
		steps[0] = "MUTATED"
		out := p.Steps()
		out[len(out)-1] = "MUTATED"
		if !reflect.DeepEqual(p.Steps(), want) {
			t.Fatalf("the path changed through a shared slice: %v, want %v", p.Steps(), want)
		}
	})
}
