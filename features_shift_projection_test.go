package main_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/cucumber/godog"

	inboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/inbound/kafka"
	outboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

// shiftState is the ADR 0031 slice of the BDD world: the REAL consumers over
// the in-memory copy, fed the bytes the Kafka loop would hand them, and the
// REAL pass with a clock the scenario moves.
type shiftState struct {
	store   *memory.ShiftProjectionStore
	outbox  *memory.OutboxRepo
	backlog *inboundkafka.PathBacklogConsumer
	heads   *inboundkafka.PathHeadcountConsumer
	project *usecases.ProjectShift
	now     time.Time
	version int64
	seen    int // outbox messages before the latest pass
}

func newShiftState() shiftState {
	return shiftState{store: memory.NewShiftProjectionStore(), outbox: memory.NewOutboxRepo()}
}

func (w *world) theShiftProjectionIsOnAt(at string) error {
	now, err := time.Parse(time.RFC3339, at)
	if err != nil {
		return err
	}
	w.sp.now = now
	processed := memory.NewProcessedEventRepo()
	uow := memory.NewUnitOfWork(w.sp.store, w.sp.outbox, processed)
	w.sp.backlog = &inboundkafka.PathBacklogConsumer{Record: &usecases.RecordPathBacklog{UoW: uow, ProcessedEvents: processed, Store: w.sp.store}}
	w.sp.heads = &inboundkafka.PathHeadcountConsumer{Record: &usecases.RecordPathHeadcount{UoW: uow, ProcessedEvents: processed, Store: w.sp.store}}
	w.sp.project = &usecases.ProjectShift{
		Store: w.sp.store, Plans: memory.NewLabourPlanRepo(), Outbox: w.sp.outbox, Encoder: outboundkafka.NewEncoder(),
		UnitOfWork: uow, Params: shiftprojection.DefaultParams(), Now: func() time.Time { return w.sp.now },
	}
	return nil
}

func (w *world) publishSnapshot(handle func(context.Context, []byte) error, typ string, data map[string]any) error {
	w.sp.version++
	data["version"], data["observed_at"] = w.sp.version, w.sp.now.Format(time.RFC3339)
	value, err := json.Marshal(map[string]any{
		"specversion": "1.0", "id": fmt.Sprintf("bdd-shift-%d", w.sp.version), "source": "/bdd", "type": typ,
		"time": w.sp.now.Format(time.RFC3339), "datacontenttype": "application/json", "data": data,
	})
	if err != nil {
		return err
	}
	return handle(context.Background(), value)
}

func (w *world) publishHeads(path string, heads int) error {
	return w.publishSnapshot(w.sp.heads.HandleMessage, "com.warehouse.wes.workforce-management.assignment.PathHeadcountSampled",
		map[string]any{"site_code": "SIM1", "path_id": strings.ToUpper(path), "working_heads": heads, "on_break_heads": 0})
}

func (w *world) pathHadHeads(path string, heads, minutes int) error {
	now := w.sp.now
	for m := minutes; m >= 0; m-- {
		w.sp.now = now.Add(-time.Duration(m) * time.Minute)
		if err := w.publishHeads(path, heads); err != nil {
			return err
		}
	}
	return nil
}

func (w *world) pathNowHasHeads(path string, heads int) error { return w.publishHeads(path, heads) }

func (w *world) publishBacklog(path string, completed int, buckets []map[string]any) error {
	return w.publishSnapshot(w.sp.backlog.HandleMessage, "com.warehouse.wes.work-planning.workpool.PathBacklogObserved",
		map[string]any{"site_id": "SIM1", "path_id": path, "window_seconds": 1800, "completed_units": completed, "buckets": buckets})
}

func (w *world) pathHasOpen(path string, completed int, table *godog.Table) error {
	var buckets []map[string]any
	for _, row := range table.Rows[1:] {
		units, err := strconv.Atoi(row.Cells[1].Value)
		if err != nil {
			return err
		}
		buckets = append(buckets, map[string]any{"cutoff_at": row.Cells[0].Value, "pending_units": units, "released_units": 0})
	}
	return w.publishBacklog(path, completed, buckets)
}

func (w *world) minutesPass(minutes int) {
	w.sp.now = w.sp.now.Add(time.Duration(minutes) * time.Minute)
}

func (w *world) minutesPassWithBacklog(minutes int, path string, units int, cutoff string) error {
	w.minutesPass(minutes)
	if err := w.publishHeads(path, 2); err != nil {
		return err
	}
	return w.publishBacklog(path, 40, []map[string]any{{"cutoff_at": cutoff, "pending_units": units, "released_units": 0}})
}

func (w *world) theProjectionPassRuns() error {
	w.sp.seen = len(w.sp.outbox.Messages())
	_, err := w.sp.project.Execute(context.Background())
	return err
}

func (w *world) pathIs(path, state string) error {
	projections, err := w.sp.store.Projections(context.Background(), "SIM1")
	if err != nil {
		return err
	}
	for _, p := range projections {
		if p.PathID == path && string(p.State) == state {
			return nil
		}
	}
	return fmt.Errorf("want %s %s, got %+v", path, state, projections)
}

func (w *world) pathIsNeeding(path, state string, heads int) error {
	if err := w.pathIs(path, state); err != nil {
		return err
	}
	projections, err := w.sp.store.Projections(context.Background(), "SIM1")
	if err != nil {
		return err
	}
	if got := projections[0].RequiredHeads; got == nil || *got != heads {
		return fmt.Errorf("want %d required heads, got %v", heads, got)
	}
	return nil
}

func (w *world) theProjectionEventsAre(list string) error {
	var got []string
	for _, m := range w.sp.outbox.Messages()[w.sp.seen:] {
		got = append(got, m.EventType[strings.LastIndex(m.EventType, ".")+1:])
	}
	if strings.Join(got, ", ") != list {
		return fmt.Errorf("want %s, got %v", list, got)
	}
	return nil
}

func (w *world) iReadTheShiftProjection(ctx context.Context, site string) error {
	return w.record(ctx, http.MethodGet, "/sites/"+site+"/shift-projection", nil)
}

func (w *world) theShiftProjectionListsNoPaths() error {
	if got := strings.TrimSpace(string(w.body)); got != `{"site_id":"SIM1","paths":[]}` {
		return fmt.Errorf("body = %s", got)
	}
	return nil
}

func (w *world) noProjectionEventIsPublished() error {
	if n := len(w.sp.outbox.Messages()); n != 0 {
		return fmt.Errorf("%d events", n)
	}
	return nil
}

func registerShiftProjectionSteps(sc *godog.ScenarioContext, w *world) {
	sc.Step(`^the shift projection is on at "([^"]*)"$`, w.theShiftProjectionIsOnAt)
	sc.Step(`^path "([^"]*)" had (\d+) working heads for the last (\d+) minutes$`, w.pathHadHeads)
	sc.Step(`^path "([^"]*)" now has (\d+) working heads$`, w.pathNowHasHeads)
	sc.Step(`^path "([^"]*)" completed (\d+) units and has open:$`, w.pathHasOpen)
	sc.Step(`^(\d+) minutes pass with no new snapshot$`, w.minutesPass)
	sc.Step(`^(\d+) minutes pass and path "([^"]*)" has (\d+) units open for "([^"]*)"$`, w.minutesPassWithBacklog)
	sc.Step(`^the projection pass runs$`, w.theProjectionPassRuns)
	sc.Step(`^path "([^"]*)" is "([A-Z_]+)"$`, w.pathIs)
	sc.Step(`^path "([^"]*)" is "([A-Z_]+)" needing (\d+) heads$`, w.pathIsNeeding)
	sc.Step(`^the (?:last )?projection events are ([A-Za-z, ]+)$`, w.theProjectionEventsAre)
	sc.Step(`^I read the shift projection of "([^"]*)"$`, w.iReadTheShiftProjection)
	sc.Step(`^the shift projection lists no paths$`, w.theShiftProjectionListsNoPaths)
	sc.Step(`^no projection event is published$`, w.noProjectionEventIsPublished)
}
