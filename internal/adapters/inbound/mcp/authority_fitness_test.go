// Agentic Standard v2 (AS-1, ADR 0027): every MCP tool declares exactly one
// authority level. A tool that forgets, or that mutates state while claiming
// a read level, fails the build.
package mcp_test

import (
	"fmt"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// authorityKey is the pinned tools/list _meta key.
const authorityKey = "com.warehouse/authority"

// wantAuthority is the reviewed level of every tool (ADR 0027's table).
var wantAuthority = map[string]string{
	"register_process_capacity_constraint": "L3",
	"get_effective_process_capacity":       "L1",
	"get_process_path_capacity":            "L1",
	"create_capacity_plan":                 "L3",
	"publish_capacity_plan":                "L3",
	"get_capacity_plan":                    "L1",
	"declare_station_standard":             "L3",
	"list_station_standards":               "L1",
	"get_storage_capacity":                 "L1",
	"get_expected_demand":                  "L1",
	"declare_inbound_labour_standard":      "L3",
	"get_inbound_demand":                   "L1",
	"get_capacity_plan_variance":           "L1",
}

// authorityOf returns the level a tool declares and whether it is a valid
// level string (L1..L4).
func authorityOf(tool *sdk.Tool) (string, bool) {
	level, ok := tool.Meta[authorityKey].(string)
	if !ok {
		return "", false
	}
	if level == "L1" || level == "L2" || level == "L3" || level == "L4" {
		return level, true
	}
	return level, false
}

// authorityViolation returns why tool breaks the authority rule, or "": a
// tool whose ReadOnlyHint is false is L3 (no ADR grants L4 here); a read-only
// tool is L1 or L2.
func authorityViolation(tool *sdk.Tool) string {
	level, ok := authorityOf(tool)
	if !ok {
		return fmt.Sprintf("must declare exactly one authority level L1..L4 in Meta[%q], got %v", authorityKey, tool.Meta[authorityKey])
	}
	readOnly := tool.Annotations != nil && tool.Annotations.ReadOnlyHint
	if !readOnly && level != "L3" {
		return fmt.Sprintf("has ReadOnlyHint=false so it must be L3 (L4 is forbidden here), got %s", level)
	}
	if readOnly && level != "L1" && level != "L2" {
		return fmt.Sprintf("is read-only so it must be L1 or L2, got %s", level)
	}
	return ""
}

// TestEveryAgentToolDeclaresAuthority (MCP half; the A2A half lives in the
// a2a package under the same name) lists EVERY registered tool over the real
// in-memory session and asserts one valid, consistent, reviewed level each.
func TestEveryAgentToolDeclaresAuthority(t *testing.T) {
	h := newHarness(t)
	res, err := h.session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatalf("list tools: %v", err)
	}
	if len(res.Tools) == 0 {
		t.Fatal("no tools registered; the sensor is looking at nothing")
	}
	seen := map[string]bool{}
	for _, tool := range res.Tools {
		seen[tool.Name] = true
		if v := authorityViolation(tool); v != "" {
			t.Errorf("tool %q %s", tool.Name, v)
		}
		wantLevel, known := wantAuthority[tool.Name]
		if !known {
			t.Errorf("unexpected tool %q on the registry", tool.Name)
			continue
		}
		if level, _ := authorityOf(tool); level != wantLevel {
			t.Errorf("tool %q authority = %q, want %q", tool.Name, level, wantLevel)
		}
	}
	for name := range wantAuthority {
		if !seen[name] {
			t.Errorf("tool %q missing from the registry", name)
		}
	}
}

// TestToolAuthoritySensorFailsOnBadTools proves the sensor can fail.
func TestToolAuthoritySensorFailsOnBadTools(t *testing.T) {
	cases := []struct {
		name     string
		meta     sdk.Meta
		readOnly bool
		bad      bool
	}{
		{"read L1", sdk.Meta{authorityKey: "L1"}, true, false},
		{"read L2", sdk.Meta{authorityKey: "L2"}, true, false},
		{"write L3", sdk.Meta{authorityKey: "L3"}, false, false},
		{"missing", nil, true, true},
		{"unknown level", sdk.Meta{authorityKey: "L5"}, true, true},
		{"write L4", sdk.Meta{authorityKey: "L4"}, false, true},
		{"write L1", sdk.Meta{authorityKey: "L1"}, false, true},
		{"read L3", sdk.Meta{authorityKey: "L3"}, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tool := &sdk.Tool{Name: "x", Meta: tc.meta, Annotations: &sdk.ToolAnnotations{ReadOnlyHint: tc.readOnly}}
			if got := authorityViolation(tool) != ""; got != tc.bad {
				t.Fatalf("violation=%v, want %v", got, tc.bad)
			}
		})
	}
}
