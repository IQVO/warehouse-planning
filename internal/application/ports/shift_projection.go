package ports

import (
	"context"
	"time"

	"github.com/claudioed/warehouse-planning/internal/application/outbox"
	"github.com/claudioed/warehouse-planning/internal/domain/labourplan"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

// ShiftProjectionStore keeps the local copies of the backlog and head-count
// snapshots and the projection state (docs/adr/0031). Inside a UnitOfWork it
// joins the transaction carried in ctx.
type ShiftProjectionStore interface {
	// SaveBacklog replaces the snapshot of (site, source path) when b has a
	// greater version, and reports whether it did.
	SaveBacklog(ctx context.Context, b shiftprojection.Backlog) (bool, error)
	// SaveHeadcount appends the sample when its version is greater than every
	// stored one of the path, drops samples observed more than
	// shiftprojection.HeadcountRetention before it, and reports whether it was appended.
	SaveHeadcount(ctx context.Context, h shiftprojection.Headcount) (bool, error)
	// Keys lists every path with a snapshot, ordered by site then path.
	Keys(ctx context.Context) ([]shiftprojection.Key, error)
	// Claim locks the path's state for the unit of work; claimed is false
	// when another instance holds it.
	Claim(ctx context.Context, key shiftprojection.Key) (state shiftprojection.PathState, claimed bool, err error)
	// Inputs reads the path's snapshots (Plan is left nil).
	Inputs(ctx context.Context, key shiftprojection.Key) (shiftprojection.Inputs, error)
	// SaveState stores the state of a claimed path.
	SaveState(ctx context.Context, key shiftprojection.Key, state shiftprojection.PathState) error
	// Projections are the last evaluations of a site, ordered by path id;
	// empty, never nil, when nothing is known.
	Projections(ctx context.Context, siteID string) ([]shiftprojection.Projection, error)
}

// CoveringLabourPlanFinder finds the labour plan of (site, path) whose shift
// window [shift_start, shift_start+hours) holds at; with several, the latest
// shift_start, then the greatest shift id.
type CoveringLabourPlanFinder interface {
	CoveringPlan(ctx context.Context, siteID, pathID string, at time.Time) (*labourplan.Plan, bool, error)
}

// ShiftProjectionEncoder turns shift projection events into outbox messages
// on the integration topic.
type ShiftProjectionEncoder interface {
	EncodeShiftProjectionEvents(events ...shiftprojection.Event) ([]outbox.Message, error)
}
