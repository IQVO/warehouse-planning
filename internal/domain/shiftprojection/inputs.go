// Package shiftprojection is the in-shift projection (docs/adr/0031): per
// (site, process path), will the open backlog be done before its cutoffs with
// the heads now working. It only projects and alerts; it moves nobody and
// holds counts, never an associate.
//
// The package performs NO I/O and imports nothing from this module but
// labourplan's canonical path code.
package shiftprojection

import (
	"errors"
	"time"

	"github.com/claudioed/warehouse-planning/internal/domain/labourplan"
)

// MaxCount bounds every count a snapshot carries.
const MaxCount = 2147483647

// MaxWindow bounds a backlog snapshot's completed-units window.
const MaxWindow time.Duration = 86_400_000_000_000 // 24 h

// ErrInvalidSnapshot is returned for a snapshot the projection cannot use.
var ErrInvalidSnapshot = errors.New("shiftprojection: invalid snapshot")

// Key identifies one projected path: a site and a canonical path id.
type Key struct {
	SiteID string
	PathID string
}

// KeyOf joins a site and a producer's path id on the canonical form.
func KeyOf(siteID, pathID string) Key {
	return Key{SiteID: siteID, PathID: labourplan.CanonicalPathID(pathID)}
}

// Bucket is the open work of one cutoff.
type Bucket struct {
	CutoffAt      time.Time
	PendingUnits  int
	ReleasedUnits int
}

// Backlog is one PathBacklogObserved snapshot (wes-work-planning ADR 0060):
// the full open work of a path by cutoff and the units completed in the
// window before ObservedAt. SourcePathID is the producer's own path id; two
// source ids with one canonical form are summed.
type Backlog struct {
	SiteID         string
	SourcePathID   string
	ObservedAt     time.Time
	Version        int64
	Window         time.Duration
	CompletedUnits int
	Buckets        []Bucket
}

// Key is the path the snapshot belongs to.
func (b Backlog) Key() Key { return KeyOf(b.SiteID, b.SourcePathID) }

// Validate refuses a snapshot without identity, time or version, with a
// negative or oversized count, or with a window outside (0, MaxWindow].
func (b Backlog) Validate() error {
	k := b.Key()
	if k.SiteID == "" || k.PathID == "" || b.ObservedAt.IsZero() || b.Version < 1 ||
		b.Window <= 0 || b.Window > MaxWindow || !validCount(b.CompletedUnits) {
		return ErrInvalidSnapshot
	}
	for _, bucket := range b.Buckets {
		if bucket.CutoffAt.IsZero() || !validCount(bucket.PendingUnits) || !validCount(bucket.ReleasedUnits) {
			return ErrInvalidSnapshot
		}
	}
	return nil
}

// Headcount is one PathHeadcountSampled snapshot (workforce-management ADR
// 0049): counts only. WorkingHeads excludes people on a break.
type Headcount struct {
	SiteID       string
	PathID       string
	WorkingHeads int
	OnBreakHeads int
	ObservedAt   time.Time
	Version      int64
}

// Key is the path the sample belongs to.
func (h Headcount) Key() Key { return KeyOf(h.SiteID, h.PathID) }

// Validate refuses a sample without identity, time or version, or with a
// negative or oversized count.
func (h Headcount) Validate() error {
	k := h.Key()
	if k.SiteID == "" || k.PathID == "" || h.ObservedAt.IsZero() || h.Version < 1 ||
		!validCount(h.WorkingHeads) || !validCount(h.OnBreakHeads) {
		return ErrInvalidSnapshot
	}
	return nil
}

func (h Headcount) staffed() bool { return h.WorkingHeads > 0 || h.OnBreakHeads > 0 }

func validCount(n int) bool { return n >= 0 && n <= MaxCount }

// Plan is what the projection reads of the labour plan that covers now.
type Plan struct {
	RateUnitsPerHour  float64
	InstalledStations int
}

// Inputs is everything known about one path.
type Inputs struct {
	// Backlogs is the latest snapshot of each source path id.
	Backlogs []Backlog
	// SiteBacklogSeenAt is the newest backlog observation of any path of the
	// site: proof the producer is publishing.
	SiteBacklogSeenAt time.Time
	// Headcounts is the sample history of the path, oldest first.
	Headcounts []Headcount
	// SiteHeadcountSeenAt is the newest head-count observation of any path of
	// the site.
	SiteHeadcountSeenAt time.Time
	// Plan is the labour plan covering now, nil when none does.
	Plan *Plan
}
