# ADR 0031: The shift projection

## Status

Accepted (2026-12-26). Additive and off by default. Extends ADR 0023 (the labour plan) and ADR 0006 (event types).

## Context

A planner cannot see during a shift whether a process path will finish before its cutoffs with the people now on it.
Two producers now publish what that needs, as full snapshots with a per-key version:

- wes-work-planning `PathBacklogObserved` (its ADR 0060): open work units by cutoff and the units completed in a
  window, per (site, path).
- workforce-management `PathHeadcountSampled` (its ADR 0049): working and on-break heads per (site, path). Counts
  only.

The pinned wes-work-planning spec was refreshed after that producer added the count channel it consumes
(`warehouse.inventory.events`) and an optional `count` block on `WorkReleased`: `PathBacklogObserved` is unchanged
and this context reads nothing else from the producer's topic.

This context owns the labour plan (rate, installed stations, shift window), the other input.

## Decision

### Local copies

Each snapshot replaces or extends the copy only when its `version` is greater than the stored one; the CloudEvents id
is claimed in the same unit of work. The join key is `(site code, canonical path id)` (`CanonicalPathID`: trimmed,
upper case). Two producer path ids with one canonical form are summed. A path that does not match shows `UNKNOWN`.
Head-count samples are kept for 25 hours behind the newest one. No associate id is received or stored.

### Formulas

Per (site, path), at time `t`, buffer `b` (default 10 min):

```
[o-W, o)  = the window of the newest backlog snapshot (observed_at o, window_seconds W)
C         = completed_units of the current snapshots
HH        = time-weighted integral of working_heads over [o-W, o), in hours
r         = C / HH            if C >= 10 and HH >= 0.25 and the window is covered   rate_source = observed
          = LabourPlan rate   else, if enabled and a plan covers t                  rate_source = labour_plan
          = unknown           else                                                  state = UNKNOWN, never alerts
H         = latest working_heads
c1<c2<... = cutoffs with open units after t and within 12 h; overdue units are inside every B_k.
            With no such cutoff, the latest overdue cutoff is the only one.
B_k       = sum of (pending + released) units with cutoff <= c_k
F_k       = t + B_k / (r x H)                       (absent when H = 0)
AT_RISK_k = B_k > 0 and (H = 0 or F_k > c_k - b)
T_k       = (c_k - b - t) in hours
req_k     = ceil(B_k / (r x T_k))   if T_k > 0; else the cutoff is LATE and left out of req
req       = min(max_k req_k, installed_stations of the covering plan); absent when only late cutoffs have work
```

A window is **covered** when a sample at or before its start is known and no sample with people on the path was
followed by more than the stale limit of silence. Without that, `HH` is too small and the rate too high.

A path with no open work needs no rate: it is `OK` with `req = 0`.

### Staleness

A path with no backlog snapshot or no head-count sample ever is `UNKNOWN`. An input older than three producer
intervals (`SHIFT_PROJECTION_BACKLOG_INTERVAL`, `SHIFT_PROJECTION_HEADCOUNT_INTERVAL`, default 1 min) makes the path
`STALE`: no alert and no clear. One exception: an empty snapshot (a drained path, an emptied path) is published once
and never again, so it stays current while the same producer is heard from for another path of the site.

### Hysteresis

An alert is latched per (site, path, cutoff) and raised on the first at-risk evaluation. It clears after two passes in
a row with `c_k - b - F_k >= 10 min`, or at once when `B_k = 0`. A `STALE` or `UNKNOWN` pass breaks the row. A passed
cutoff stays latched until its units are done.

### Output

`SHIFT_PROJECTION_INTERVAL` (default `0`, off) runs a scheduled pass. Per path, one transaction locks the state row
(`SKIP LOCKED`), evaluates, inserts the events into the outbox and saves the state; a path evaluated less than 0.9 of
an interval ago is skipped. On `warehouse.warehouse-planning.events`, key and `subject` `<site_id>/<path_id>`, types
`com.warehouse.wes.warehouse-planning.shiftprojection.<EventName>`:

- `PathProjectionUpdated`: a full snapshot with a per-path `version`. Published each pass while there is open work or
  a head on the path; an idle or `STALE` path is published once.
- `CutoffAtRisk` and `CutoffRiskCleared`: once per latch change.

Unknown optional members are omitted, `working_heads` included when no sample was ever received.
`GET /sites/{siteId}/shift-projection` returns the last evaluation of each path (`paths: []` when nothing is known;
`503 shift-projection-unavailable` when the store cannot be read).

The projection alerts. It moves nobody and changes no labour plan or capacity plan.

### Configuration

All optional. Each consumer runs only when its group is set (`PATH_BACKLOG_CONSUMER_GROUP`,
`PATH_HEADCOUNT_CONSUMER_GROUP`). Tunables: `SHIFT_PROJECTION_BUFFER`, `SHIFT_PROJECTION_MIN_COMPLETED_UNITS`,
`SHIFT_PROJECTION_MIN_HEAD_HOURS`, `SHIFT_PROJECTION_PLAN_RATE_FALLBACK` (default `false`). An unusable value is a
boot error.

The plan-rate fallback is **off by default**: `rate_units_per_hour` is in forecast "units" (ADR 0023), which nothing
defines as a work unit (one order line or demand leg). Turn it on only where the two are the same measure.

## Consequences

- Coverage is partial: only work wes-work-planning plans. Pack, SLAM and rebin tasks and orders not yet enqueued are
  not projected.
- The join on exact canonical path ids is not verified against live data; a mismatch shows as `UNKNOWN`.
- A head count of 0 on a path that was never sampled is indistinguishable from "not known" and shows `UNKNOWN`.
- When every path of a site empties or drains at once, its zero snapshots go `STALE` after three intervals.
- Each applied snapshot adds one `processed_events` row.
- Rejected: replaying task events here to rebuild the backlog; no producer event carries it.
