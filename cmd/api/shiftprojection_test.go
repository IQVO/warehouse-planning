package main

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	inboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/inbound/kafka"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

func envOf(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

// Unset, the projection adds no consumer, no pass and no worker.
func TestShiftProjectionIsOffByDefault(t *testing.T) {
	c, err := loadProjectionConfig(envOf(nil))
	if err != nil || c.interval != 0 || c.params != shiftprojection.DefaultParams() {
		t.Fatalf("config = %+v %v", c, err)
	}
	specs, groups := c.consumerSpecs(adapters{}, slog.Default())
	if len(specs) != 0 || len(groups) != 0 {
		t.Fatalf("specs = %+v %v", specs, groups)
	}
	if w, _ := startShiftProjection(c, adapters{}, slog.Default()); w != nil {
		t.Fatal("a pass started with no interval")
	}
	if workers, _ := withShiftProjection(c, adapters{}, slog.Default(), nil, func() {}); len(workers) != 0 {
		t.Fatalf("workers = %v", workers)
	}
}

func TestShiftProjectionConfigured(t *testing.T) {
	c, err := loadProjectionConfig(envOf(map[string]string{
		envPathBacklogGroup: "g-backlog", envPathHeadcountGroup: "g-heads", envProjectionInterval: "1h",
		envProjectionBuffer: "0s", envProjectionBacklogInterval: "2m", envProjectionHeadsInterval: "30s",
		envProjectionMinUnits: "5", envProjectionMinHeadHours: "0.5", envProjectionPlanRate: "true",
	}))
	p := c.params
	if err != nil || c.interval != time.Hour || p.Buffer != 0 || p.BacklogStaleAfter != 6*time.Minute ||
		p.HeadcountStaleAfter != 90*time.Second || p.MinCompletedUnits != 5 || p.MinHeadHours != 0.5 || !p.PlanRateFallback {
		t.Fatalf("config = %+v %v", c, err)
	}
}

func TestShiftProjectionWorkers(t *testing.T) {
	c := projectionConfig{backlogGroup: "g-backlog", headcountGroup: "g-heads", interval: time.Hour}
	specs, groups := c.consumerSpecs(adapters{}, slog.Default())
	if len(specs) != 2 || specs[0].topic != inboundkafka.WorkPlanningTopic || specs[1].topic != inboundkafka.LaborTopic ||
		groups[specs[0].groupEnv] != "g-backlog" || groups[specs[1].groupEnv] != "g-heads" {
		t.Fatalf("specs = %+v %v", specs, groups)
	}
	for _, spec := range specs {
		if err := spec.build([]string{"127.0.0.1:1"}, groups[spec.groupEnv]).Close(); err != nil {
			t.Fatal(err)
		}
	}
	closed := false
	workers, closeAll := withShiftProjection(c, adapters{}, slog.Default(), nil, func() { closed = true })
	closeAll()
	if len(workers) != 1 || !closed {
		t.Fatalf("workers = %v closed = %v", workers, closed)
	}
	<-workers[0].done
}

func TestShiftProjectionUnusableValuesAreBootErrors(t *testing.T) {
	for name, value := range map[string]string{
		envProjectionInterval: "soon", envProjectionBuffer: "-1m", envProjectionBacklogInterval: "0s",
		envProjectionHeadsInterval: "x", envProjectionMinUnits: "0", envProjectionMinHeadHours: "0", envProjectionPlanRate: "maybe",
	} {
		if _, err := loadProjectionConfig(envOf(map[string]string{name: value})); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s=%q: %v", name, value, err)
		}
	}
}

func TestShiftProjectionHeadcountGroupMustNotBeTheLaborGroup(t *testing.T) {
	_, err := loadProjectionConfig(envOf(map[string]string{envPathHeadcountGroup: "g", envLaborGroup: "g"}))
	if err == nil || !strings.Contains(err.Error(), envPathHeadcountGroup) {
		t.Fatalf("err = %v", err)
	}
}
