package memory_test

import (
	"testing"

	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/repocontract"
	"github.com/claudioed/warehouse-planning/internal/application/ports"
)

var _ ports.ScheduledShiftRepository = (*memory.ScheduledShiftRepo)(nil)

// The in-memory double shows the behaviour the Postgres adapter shows
// (postgres/scheduled_shift_integration_test.go runs the same suite).
func TestScheduledShiftDoubleSatisfiesTheRepositoryContract(t *testing.T) {
	repocontract.RunScheduledShifts(t, func(*testing.T) ports.ScheduledShiftRepository { return memory.NewScheduledShiftRepo() })
}
