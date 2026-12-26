package kafka

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/claudioed/warehouse-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

// typePathHeadcountSampled is workforce-management's ADR 0049 snapshot on
// LaborTopic. It carries counts only.
const typePathHeadcountSampled = "com.warehouse.wes.workforce-management.assignment.PathHeadcountSampled"

const pathHeadcountConsumerName = "path-headcount-consumer"

// pathHeadcountData mirrors the producer's `data`; nothing is imported from it.
type pathHeadcountData struct {
	SiteCode     string `json:"site_code"`
	PathID       string `json:"path_id"`
	WorkingHeads *int   `json:"working_heads"`
	OnBreakHeads int    `json:"on_break_heads"`
	ObservedAt   string `json:"observed_at"`
	Version      int64  `json:"version"`
}

// PathHeadcountConsumer keeps the local head-count history.
type PathHeadcountConsumer struct {
	snapshotConsumer
	Record *usecases.RecordPathHeadcount
}

// NewPathHeadcountConsumer reads LaborTopic under its own groupID (env
// configured, never a literal).
func NewPathHeadcountConsumer(brokers []string, groupID string, record *usecases.RecordPathHeadcount, logger *slog.Logger) *PathHeadcountConsumer {
	return &PathHeadcountConsumer{snapshotConsumer: newSnapshotConsumer(brokers, LaborTopic, groupID, logger), Record: record}
}

// Run consumes until ctx is cancelled or the reader fails.
func (c *PathHeadcountConsumer) Run(ctx context.Context) error {
	return c.run(ctx, "path headcount consumer", c.HandleMessage)
}

// HandleMessage applies one PathHeadcountSampled, with the same error classes
// as PathBacklogConsumer.HandleMessage.
func (c *PathHeadcountConsumer) HandleMessage(ctx context.Context, value []byte) error {
	e, err := cloudevents.Decode(value)
	if err != nil {
		return poisonError("not a CloudEvents 1.0 message", err)
	}
	if e.Type() != typePathHeadcountSampled {
		return nil
	}
	sample, err := headcountFrom(safeDataAs(e))
	if err != nil {
		return poisonError(fmt.Sprintf("%s %s", e.Type(), e.ID()), err)
	}
	if _, err := c.Record.Handle(ctx, pathHeadcountConsumerName, e.ID(), sample); err != nil {
		return fmt.Errorf("record path headcount: %w", err)
	}
	return nil
}

func headcountFrom(dataAs func(any) error) (shiftprojection.Headcount, error) {
	var data pathHeadcountData
	if err := dataAs(&data); err != nil {
		return shiftprojection.Headcount{}, fmt.Errorf("malformed payload: %w", err)
	}
	if data.WorkingHeads == nil {
		return shiftprojection.Headcount{}, fmt.Errorf("%w: working_heads is missing", shiftprojection.ErrInvalidSnapshot)
	}
	observedAt, err := snapshotTime("observed_at", data.ObservedAt)
	if err != nil {
		return shiftprojection.Headcount{}, err
	}
	h := shiftprojection.Headcount{
		SiteID: data.SiteCode, PathID: data.PathID, WorkingHeads: *data.WorkingHeads,
		OnBreakHeads: data.OnBreakHeads, ObservedAt: observedAt, Version: data.Version,
	}
	return h, h.Validate()
}
