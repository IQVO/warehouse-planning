package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/claudioed/warehouse-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

// WorkPlanningTopic is wes-work-planning's integration topic.
const WorkPlanningTopic = "warehouse.work-planning.events"

// typePathBacklogObserved is wes-work-planning's ADR 0060 snapshot, the only
// type acted on; every other type on the topic is acknowledged and ignored.
const typePathBacklogObserved = "com.warehouse.wes.work-planning.workpool.PathBacklogObserved"

const pathBacklogConsumerName = "path-backlog-consumer"

// pathBacklogData mirrors the producer's `data`; nothing is imported from it.
type pathBacklogData struct {
	SiteID         string `json:"site_id"`
	PathID         string `json:"path_id"`
	ObservedAt     string `json:"observed_at"`
	Version        int64  `json:"version"`
	WindowSeconds  int64  `json:"window_seconds"`
	CompletedUnits int    `json:"completed_units"`
	Buckets        []struct {
		CutoffAt      string `json:"cutoff_at"`
		PendingUnits  int    `json:"pending_units"`
		ReleasedUnits int    `json:"released_units"`
	} `json:"buckets"`
}

// PathBacklogConsumer keeps the local copy of the backlog snapshots.
type PathBacklogConsumer struct {
	snapshotConsumer
	Record *usecases.RecordPathBacklog
}

// NewPathBacklogConsumer reads WorkPlanningTopic under groupID (env
// configured, never a literal).
func NewPathBacklogConsumer(brokers []string, groupID string, record *usecases.RecordPathBacklog, logger *slog.Logger) *PathBacklogConsumer {
	return &PathBacklogConsumer{snapshotConsumer: newSnapshotConsumer(brokers, WorkPlanningTopic, groupID, logger), Record: record}
}

// Run consumes until ctx is cancelled or the reader fails.
func (c *PathBacklogConsumer) Run(ctx context.Context) error {
	return c.run(ctx, "path backlog consumer", c.HandleMessage)
}

// HandleMessage applies one PathBacklogObserved. It returns nil for another
// type, a duplicate or an older version, an error wrapping errPoison for an
// unusable message and any other error for a transient failure.
func (c *PathBacklogConsumer) HandleMessage(ctx context.Context, value []byte) error {
	e, err := cloudevents.Decode(value)
	if err != nil {
		return poisonError("not a CloudEvents 1.0 message", err)
	}
	if e.Type() != typePathBacklogObserved {
		return nil
	}
	backlog, err := backlogFrom(safeDataAs(e))
	if err != nil {
		return poisonError(fmt.Sprintf("%s %s", e.Type(), e.ID()), err)
	}
	if _, err := c.Record.Handle(ctx, pathBacklogConsumerName, e.ID(), backlog); err != nil {
		return fmt.Errorf("record path backlog: %w", err)
	}
	return nil
}

func backlogFrom(dataAs func(any) error) (shiftprojection.Backlog, error) {
	var data pathBacklogData
	if err := dataAs(&data); err != nil {
		return shiftprojection.Backlog{}, fmt.Errorf("malformed payload: %w", err)
	}
	observedAt, err := snapshotTime("observed_at", data.ObservedAt)
	if err != nil {
		return shiftprojection.Backlog{}, err
	}
	// Bounded before the multiplication so a huge value cannot wrap.
	if data.WindowSeconds <= 0 || data.WindowSeconds > int64(shiftprojection.MaxWindow/time.Second) {
		return shiftprojection.Backlog{}, fmt.Errorf("%w: window_seconds", shiftprojection.ErrInvalidSnapshot)
	}
	b := shiftprojection.Backlog{
		SiteID: data.SiteID, SourcePathID: data.PathID, ObservedAt: observedAt, Version: data.Version,
		Window: time.Duration(data.WindowSeconds) * time.Second, CompletedUnits: data.CompletedUnits,
	}
	for _, bucket := range data.Buckets {
		cutoff, err := snapshotTime("cutoff_at", bucket.CutoffAt)
		if err != nil {
			return shiftprojection.Backlog{}, err
		}
		b.Buckets = append(b.Buckets, shiftprojection.Bucket{CutoffAt: cutoff, PendingUnits: bucket.PendingUnits, ReleasedUnits: bucket.ReleasedUnits})
	}
	return b, b.Validate()
}

// snapshotTime parses an RFC 3339 instant of a snapshot, at the microsecond
// precision the store keeps. Years outside 1..9999 once in UTC are refused.
func snapshotTime(name, raw string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil || t.UTC().Year() < 1 || t.UTC().Year() > 9999 {
		return time.Time{}, fmt.Errorf("%w: %s is not a usable RFC 3339 instant", shiftprojection.ErrInvalidSnapshot, name)
	}
	return t.UTC().Truncate(time.Microsecond), nil
}
