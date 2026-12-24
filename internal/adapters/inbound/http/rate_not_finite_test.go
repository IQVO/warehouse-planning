package http

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/claudioed/warehouse-planning/internal/domain/observed"
	"github.com/claudioed/warehouse-planning/internal/domain/processcapacity"
)

// Every non-finite derived rate (a tiny conversion factor, a huge station
// product, a tiny tasks_per_order) is a 422 rate-not-finite, never a 500
// (PBT.md O1, fixed).
func TestNonFiniteRatesAre422RateNotFinite(t *testing.T) {
	for _, target := range []error{processcapacity.ErrRateNotFinite, observed.ErrRateNotFinite} {
		wrapped := fmt.Errorf("compose: %w", target)
		if got := statusFor(wrapped); got != http.StatusUnprocessableEntity {
			t.Errorf("statusFor(%v) = %d, want 422", target, got)
		}
		if got := problemFor(wrapped).slug; got != "rate-not-finite" {
			t.Errorf("problemFor(%v).slug = %q, want rate-not-finite", target, got)
		}
	}
	if errors.Is(processcapacity.ErrRateNotFinite, observed.ErrRateNotFinite) {
		t.Fatal("the two sentinels must stay distinct")
	}
}
