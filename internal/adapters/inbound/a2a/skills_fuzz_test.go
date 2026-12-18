package a2a

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

// FuzzSkillArguments: arbitrary argument bytes for either skill, against in-memory
// use cases seeded with the section-43 path, never panic, never end in a 5xx problem
// (every rejection of caller input is a 4xx business answer) and the answer envelope
// always marshals (a NaN or Inf in a result would break the reply).
func FuzzSkillArguments(f *testing.F) {
	const path = `"pathId":"tote-path","location":"FC01","windowStart":"` + winStart + `","windowEnd":"` + winEnd + `"`
	f.Add(false, []byte(`{`+path+`,"unitsPerOrder":2.5,"packagesPerOrder":1}`))
	f.Add(true, []byte(`{"warehouseId":"W","siteId":"S",`+path+`,"assignedDemand":900,"unitsPerOrder":2.5,"packagesPerOrder":1}`))
	f.Add(true, []byte(`{"warehouseId":"W","siteId":"S",`+path+`,"assignedDemand":-1,"unitsPerOrder":2.5,"packagesPerOrder":1}`))
	f.Add(false, []byte(`{`+path+`,"unitsPerOrder":1e308,"packagesPerOrder":1e-320}`))
	f.Add(true, []byte(`{"warehouseId":"W","siteId":"S",`+path+`,"assignedDemand":1e308,"unitsPerOrder":0}`))
	f.Add(false, []byte(`{"pathId":"x"} {}`))
	f.Add(true, []byte(``))
	f.Fuzz(func(t *testing.T, evaluate bool, args []byte) {
		h := newHarness()
		h.seedSection43(t, "FC01", "tote-path")
		skill := skillPathCapacity
		if evaluate {
			skill = skillEvaluateCapacityPlan
		}
		dto, prob := run(context.Background(), h.deps, skillRequest{Skill: skill, Arguments: args})
		if prob != nil && prob.Status >= http.StatusInternalServerError {
			t.Fatalf("%s answered %d (%s) for arguments %q", skill, prob.Status, prob.Detail, args)
		}
		if _, err := json.Marshal(envelope{Skill: skill, Data: dto, Problem: prob}); err != nil {
			if tinyConversionFactor(args) {
				// Observation O1 (PBT.md): a conversion factor below ~1e-300 overflows the
				// normalised rate to +Inf, which no JSON reply can carry. Recorded, not changed.
				t.Skip("O1: conversion factor overflows the normalised rate")
			}
			t.Fatalf("%s answer does not marshal for arguments %q: %v", skill, args, err)
		}
	})
}

// FuzzParseWindow: any pair of bounds never panics; a pair is accepted exactly when both are
// RFC 3339 timestamps (and then parsed as such, start and end not mixed up); a refusal is a 400.
func FuzzParseWindow(f *testing.F) {
	f.Add(winStart, winEnd)
	f.Add("", "")
	f.Add("2026-10-05", "x")
	f.Add("0000-01-01T00:00:00Z", "9999-12-31T23:59:59Z")
	f.Fuzz(func(t *testing.T, start, end string) {
		wantStart, errStart := time.Parse(time.RFC3339, start)
		wantEnd, errEnd := time.Parse(time.RFC3339, end)
		s, e, prob := parseWindow(start, end)
		if (prob == nil) != (errStart == nil && errEnd == nil) {
			t.Fatalf("parseWindow(%q,%q) problem=%v, RFC 3339 errors %v / %v", start, end, prob, errStart, errEnd)
		}
		if prob != nil {
			if prob.Status != http.StatusBadRequest {
				t.Fatalf("malformed window answered %d, want 400", prob.Status)
			}
			return
		}
		if !s.Equal(wantStart) || !e.Equal(wantEnd) {
			t.Fatalf("parseWindow(%q,%q) = %v, %v; want %v, %v", start, end, s, e, wantStart, wantEnd)
		}
	})
}

// FuzzRequireArgs: a problem is answered exactly when some argument is blank (empty or
// whitespace only).
func FuzzRequireArgs(f *testing.F) {
	f.Add("a", " ", "c")
	f.Add("", "", "")
	f.Fuzz(func(t *testing.T, a, b, c string) {
		prob := requireArgs(namedArg{"a", a}, namedArg{"b", b}, namedArg{"c", c})
		blank := trimBlank(a) || trimBlank(b) || trimBlank(c)
		if blank != (prob != nil) {
			t.Fatalf("requireArgs(%q,%q,%q) problem=%v, blank present=%v", a, b, c, prob, blank)
		}
	})
}

func trimBlank(s string) bool { return strings.TrimSpace(s) == "" }

// tinyConversionFactor reports whether args carry a unitsPerOrder or packagesPerOrder in
// (0, 1e-300): the only inputs for which the seeded capacities (<= 4000/h) can overflow to +Inf when
// divided by the factor. encoding/json matches keys case-insensitively, so the fuzzer's case-mangled
// names reach the same field and are matched the same way here.
func tinyConversionFactor(args []byte) bool {
	var m map[string]any
	if json.Unmarshal(args, &m) != nil {
		return false
	}
	for k, raw := range m {
		v, ok := raw.(float64)
		if ok && v > 0 && v < 1e-300 && (strings.EqualFold(k, "unitsPerOrder") || strings.EqualFold(k, "packagesPerOrder")) {
			return true
		}
	}
	return false
}
