package mcp_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/claudioed/warehouse-planning/internal/domain/capacityplan"
)

// update regenerates testdata/tool_registry.golden.json:
//
//	go test ./internal/adapters/inbound/mcp -run TestToolRegistryGolden -update
var update = flag.Bool("update", false, "rewrite the MCP tool registry golden file")

// failingPlans is a CapacityPlanRepository whose reads fail with an
// infrastructure error carrying a would-be secret.
type failingPlans struct{}

func (failingPlans) Save(context.Context, *capacityplan.CapacityPlan) error {
	return errors.New("boom")
}
func (failingPlans) FindByID(context.Context, string) (*capacityplan.CapacityPlan, error) {
	return nil, errors.New("postgres dsn secret unreachable")
}
func (failingPlans) FindPublished(context.Context, capacityplan.SupersedeKey, string) (*capacityplan.CapacityPlan, error) {
	return nil, errors.New("postgres dsn secret unreachable")
}

func callParams(name string, args map[string]any) *sdk.CallToolParams {
	return &sdk.CallToolParams{Name: name, Arguments: args}
}

var wantTools = map[string]bool{ // name -> read-only
	"register_process_capacity_constraint": false,
	"get_effective_process_capacity":       true,
	"get_process_path_capacity":            true,
	"create_capacity_plan":                 false,
	"publish_capacity_plan":                false,
	"get_capacity_plan":                    true,
	"declare_station_standard":             false,
	"list_station_standards":               true,
	"get_storage_capacity":                 true,
	"get_expected_demand":                  true,
	"declare_inbound_labour_standard":      false,
	"get_inbound_demand":                   true,
	"get_capacity_plan_variance":           true,
}

// maxTools is the tool budget. It was 8; the station-capacity composition
// (ADR 0002) adds declare_station_standard, list_station_standards and
// get_storage_capacity, so it became 10; demand ingestion (ADR 0004) adds
// get_expected_demand, so it became 11; inbound labour demand and observed
// capacity (ADR 0017) add declare_inbound_labour_standard, get_inbound_demand
// and get_capacity_plan_variance, so it was 14; ADR 0025 stage 2 retired
// register_process_path, so it is now 13. Raising it is a deliberate,
// reviewed act: TestToolSurface still pins the exact curated set.
const maxTools = 13

// The MCP governance charter's mechanical gate: the advertised tool set is
// exactly the curated one, within the tool budget, snake_case verb_noun,
// annotated (writes destructive, reads read-only), described, and every
// argument is snake_case and documented.
func TestToolSurface(t *testing.T) {
	h := newHarness(t)
	res, err := h.session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatalf("list tools: %v", err)
	}
	if len(res.Tools) != len(wantTools) || len(res.Tools) > maxTools {
		t.Fatalf("advertised %d tools, want exactly %d (budget %d)", len(res.Tools), len(wantTools), maxTools)
	}
	for _, tool := range res.Tools {
		readOnly, known := wantTools[tool.Name]
		if !known {
			t.Errorf("unexpected tool %q", tool.Name)
			continue
		}
		checkToolMetadata(t, tool, readOnly)
		checkToolArguments(t, tool)
	}
}

var (
	toolNaming = regexp.MustCompile(`^[a-z]+(_[a-z]+)+$`)
	argNaming  = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)
)

func checkToolMetadata(t *testing.T, tool *sdk.Tool, readOnly bool) {
	t.Helper()
	if !toolNaming.MatchString(tool.Name) {
		t.Errorf("tool %q is not snake_case verb_noun", tool.Name)
	}
	if tool.Description == "" {
		t.Errorf("tool %q has no description", tool.Name)
	}
	if tool.Annotations == nil || tool.Annotations.ReadOnlyHint != readOnly {
		t.Errorf("tool %q read-only annotation = %+v, want ReadOnlyHint=%v", tool.Name, tool.Annotations, readOnly)
		return
	}
	if !readOnly && (tool.Annotations.DestructiveHint == nil || !*tool.Annotations.DestructiveHint) {
		t.Errorf("write tool %q is not annotated destructive", tool.Name)
	}
}

func checkToolArguments(t *testing.T, tool *sdk.Tool) {
	t.Helper()
	schema, isMap := tool.InputSchema.(map[string]any)
	if !isMap {
		t.Errorf("tool %q input schema = %T", tool.Name, tool.InputSchema)
		return
	}
	props, _ := schema["properties"].(map[string]any)
	if len(props) == 0 {
		t.Errorf("tool %q has no arguments in its schema", tool.Name)
	}
	for arg, p := range props {
		if !argNaming.MatchString(arg) {
			t.Errorf("tool %q argument %q is not snake_case", tool.Name, arg)
		}
		if d, _ := p.(map[string]any)["description"].(string); d == "" {
			t.Errorf("tool %q argument %q has no description", tool.Name, arg)
		}
	}
}

// TestToolRegistryGolden pins the whole advertised registry (names,
// descriptions, annotations, input AND output schemas) byte for byte, so any
// change to what an MCP client sees shows up as a reviewed golden diff.
func TestToolRegistryGolden(t *testing.T) {
	h := newHarness(t)
	res, err := h.session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatalf("list tools: %v", err)
	}
	sort.Slice(res.Tools, func(i, j int) bool { return res.Tools[i].Name < res.Tools[j].Name })
	got, err := json.MarshalIndent(res.Tools, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')

	path := filepath.Join("testdata", "tool_registry.golden.json")
	if *update {
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, got, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden (run with -update to create it): %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("the MCP tool registry drifted from %s; review the change and re-run with -update.\ngot:\n%s", path, got)
	}
}
