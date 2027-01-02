---
description: "ADR 0029: the scheduled shift of workforce-scheduling is the single owner of the shift window. This context keeps a version-guarded local copy of its ShiftScheduled and ShiftCancelled events; a labour plan that names a scheduled_shift_id (next to the legacy shift_id) fills an omitted shift_start and hours from it, the caller always wins, and the labor consumer prefers the shift's window to the event time."
---

# ADR 0029: The scheduled shift owns the shift window

## Status

Accepted (2026-12-23). Additive for every consumer and every caller of this context: no published type, REST
field or error changes meaning, and a plan that does not name a scheduled shift is exactly what it was. Amends
the window assumption of the [ADR 0001](0001-warehouse-planning-bounded-context.md) addendum (decision 2, the
labor consumer's window) and decision 2 of [ADR 0023](0023-workload-forecast-and-labour-plan-move-here.md) (the
labour plan's `shift_start` and `hours`), for plans that name a scheduled shift. Producer side:
workforce-scheduling [ADR 0005](https://github.com/IQVO/workforce-scheduling/blob/develop/docs/adr/0005-shift-calendar-model.md)
(the calendar model, the window with offsets) and
[ADR 0009](https://github.com/IQVO/workforce-scheduling/blob/develop/docs/adr/0009-cloudevents-events-and-outbox.md)
(the events, the versions and the consumer obligation).

## Context

A labour plan's shift window, `[shift_start, shift_start + hours)`, has had two owners that never met. The
caller of `PUT /labour-plans/...` typed a `shift_start` and `hours` (ADR 0023), and the labor consumer built the
window of a LABOR constraint from the TIME OF THE EVENT, `[event time, event time + planned_hours)`, "a
documented assumption to revisit" (ADR 0001 addendum). Neither knows the dated shift calendar: a night shift
that crosses midnight, a shift rescheduled an hour later, or a night in which the clocks change.

The new context workforce-scheduling owns that calendar. It publishes `ShiftScheduled` (the full current state
of one scheduled shift: site, local date, shift code, `starts_at` and `ends_at` as RFC 3339 instants with the
offset they store, breaks, a monotonic `version`) and `ShiftCancelled` (the site, date, code and `version`, no
window) on `warehouse.workforce-scheduling.events`, key and subject the scheduled shift id. A reschedule is
`ShiftScheduled` again with a higher `version`. The producer's contract asks every consumer to deduplicate on
the CloudEvents `id`, to keep the highest `version` per `scheduled_shift_id`, and to tombstone a cancel that
arrives first: "a later `ShiftScheduled` of a lower version is refused. `ShiftCancelled` is terminal: no
higher-versioned `ShiftScheduled` follows it".

The fleet also gets a new shift key. This context's `shift_id` (`S1`, `NIGHT`) keeps its legacy meaning and
is NOT required to equal the producer's `shift_code` (it is a label this context's callers already use); the dated
key is the `scheduled_shift_id`, independent of it.

## Decision

### 1. A local copy fed by Kafka only

`ScheduledShiftConsumer` reads `warehouse.workforce-scheduling.events` (its INTEGRATION topic; the analytics
topic is never read), acts only on the full types `com.warehouse.wms.workforce-scheduling.shift.ShiftScheduled`
and `...shift.ShiftCancelled` and ignores every other type on the topic (the associate `Qualification*`
events, any later or `.v2` type). The processed-event claim (`processed_events`, consumer
`scheduled-shift-consumer`, key = the CloudEvents `id`) and the write are ONE `ports.UnitOfWork.Do`. The group id
comes from the new REQUIRED env var `SCHEDULED_SHIFT_CONSUMER_GROUP` (ADR 0016: no optional consumer, the boot
error names the variable; the chart default is `warehouse-planning-scheduled-shifts`). `cmd/mcp` and `cmd/a2a`
never start it. The consumer raises no event of its own (no loop). No REST, MCP or gRPC call to
workforce-scheduling exists or is added.

### 2. The apply rules (the producer's contract, exactly)

The copy is `scheduled_shifts` (migration 0020), one row per `scheduled_shift_id`, text keys `COLLATE "C"`, the
site, the local date, the shift code, `starts_at` and `ends_at` (`timestamptz`, microsecond precision; an
instant finer than that is refused, never truncated), the `version`, the cancel flag and its reason code, and
`as_of` (the CloudEvents `time`). One rule decides everything, `Shift.Supersedes`: an event is applied only when
its `version` is HIGHER than the stored one, whatever the order it arrives in.

| Arrives | Stored | Result |
|---|---|---|
| `ShiftScheduled` v1 | nothing | applied |
| `ShiftScheduled` v2 (a reschedule) | v1 | applied, the window is replaced |
| `ShiftScheduled` v1, late | v2 | stale, nothing changes |
| the same event id again | any | duplicate, nothing written, counted |
| `ShiftScheduled` v2, other id, same version | v2 | stale |
| `ShiftCancelled` v3 | schedule v2 | applied, the row holds no window |
| `ShiftCancelled` v3 | nothing | TOMBSTONE: a cancelled row at v3 |
| `ShiftScheduled` v1, v2 or v3 | tombstone v3 | stale: refused |
| `ShiftScheduled` v4 | tombstone v3 | applied (see below) |

The last row is the one place the copy does not simply trust the producer: its contract says no higher
`ShiftScheduled` follows a cancel, so the row can only appear if that contract is broken. The copy applies the
general rule instead of a special one, so a producer that ever re-opens a shift under a higher version is
followed, and the version guard stays one rule with no state-dependent exception. The Postgres adapter writes the
rule as the `WHERE` of its upsert (`stored.version < excluded.version`) and reports the outcome from the shape
of the statement (no row returned: stale; a row inserted: first sight, a tombstone when it is a cancel); the
memory adapter shares `Shift.OutcomeAgainst`; one repository contract suite runs on both.

### 3. Poison

A message that is not CloudEvents 1.0, or whose payload cannot be a shift (no `scheduled_shift_id`, `site`,
`shift_code` or event time, a `shift_date` that is not `YYYY-MM-DD`, a `version` below 1 or not an integer, a
`starts_at` or `ends_at` that is not RFC 3339, a window that does not end after it starts) is dead-lettered at
once to `warehouse.workforce-scheduling.events.dlq` (the fleet's poison policy, as for the other consumers),
validated before the transaction opens, counted `poison`, never applied. Any other failure is transient: the
unit of work rolls back (nothing written, the claim not recorded) and the same message is retried.

### 4. A labour plan names the scheduled shift

`PUT /labour-plans/{site_id}/{shift_id}/{path_id}` accepts an optional `scheduled_shift_id` NEXT TO `shift_id`
(which keeps its meaning and stays the identity of the plan). `hours` becomes optional in the request schema
(relaxing a required request field is not breaking; without a `scheduled_shift_id` an omitted `hours` is still
refused 422 `non-positive-hours`). With the id:

- The copy must know the shift, the shift must belong to the plan's own `site_id`, and it must not be cancelled,
  whatever else the caller sent. The shift's code is NOT compared with the plan's legacy `shift_id`: the new key is
  independent of the legacy one, which keeps its meaning (`S1`, `NIGHT`, any label the site already uses), so a plan
  named `SHIFT-AM` may name a shift whose code is `NIGHT`. Only the site is a hard fact a shift cannot change.
- An empty `scheduled_shift_id` is treated as absent (the legacy path, `hours` required as ever).
- An omitted `shift_start` is the shift's `starts_at`; an omitted `hours` is the shift's real length (decision 5).
- **A value the caller sent always wins**, even when it disagrees with the shift. When only one of the two is
  sent, the other is still filled from the shift. A plan whose caller sent either one has `window_source`
  `caller`; one whose caller sent neither has `scheduled-shift`.
- A disagreement (a sent `shift_start` that is not the shift's start, or `hours` that do not reach the shift's
  end) is recorded three ways: the response header `Window-Source: caller`, an INFO log line, and the counter
  `warehouse_planning.labour_plans.window_disagreements` (once per commit, after it succeeded, never per
  optimistic-lock retry).
- Without a `scheduled_shift_id` nothing changes: the same validation, the same stored fields, no new key in
  any answer and an unchanged event.

Where the window came from (`window_source`) is provenance, not content: replaying a plan with the window typed
explicitly and equal to the shift's revises nothing and raises nothing (no new version, no event), and the stored
provenance stays as it was. A different window, or naming another shift, is a revision as ever.

The window is a SNAPSHOT taken at the commit. A reschedule does not rewrite stored plans; the next commit of the
plan (the same request again) picks it up as a revision (version + 1, one `LabourPlanCommitted`), and a commit
that finds the shift unchanged changes nothing and raises nothing, as a PUT that equals the stored plan always did.

### 5. The window: real length, held exactly or refused

`shift_start` is the shift's start instant. The plan stores an instant, not an offset (the offset the producer's
event carries is not kept), and answers it in UTC as it always did (`2026-12-22T01:00:00Z` for `2026-12-21T22:00:00-03:00`); the producer's `shift_date` is not
recomputed. `hours` is the real ELAPSED time between the two instants, so a night shift across a daylight saving
change is 7 or 9 hours, never the nominal 8, and a half hour or a seven and a half hour window is `0.5` or `7.5`.

`hours` is a `double`, and every other part of a plan reads it through `ShiftEnd(start, hours)` (the forecast
derivation included), which truncates to the nanosecond. The window is therefore held EXACTLY when
`ShiftEnd(shift_start, hours)` is the shift's end to the nanosecond. The plain quotient `elapsed / hour` does
that for 918 of the 960 whole-minute windows up to the producer's 16 hour ceiling; for the other 42 (8h10m
among them) the quotient stops one nanosecond short and the next double above it reaches the end, so that is
the value stored (`8.166666666666668`, not `8.166666666666666`). Nothing is rounded to a coarser grain and
nothing is truncated: when neither the quotient nor the next double above it reaches the end (a window so long that
a double has fewer digits than its nanoseconds, a thousand days and a microsecond, say) the commit is refused
with **422 `scheduled-shift-window-unrepresentable`** and the caller can send `shift_start` and `hours` itself.
Every window the producer can publish (whole minutes, at most 16 hours) is representable; a test walks all 960.

### 6. Unknown and cancelled shifts: retryable 422, final 409

An unknown `scheduled_shift_id` is **422 `scheduled-shift-unknown`**, class RETRYABLE
([ADR 0026](0026-idempotency-replay-classes.md)). The copy is event-fed and a caller that has just scheduled a
shift in workforce-scheduling and then plans on it races the event: that is the read-your-own-writes gap of two
contexts, and the answer depends on state that changes without any request of the caller. A retry of the same
request executes again and succeeds once the event has landed (the end-to-end test does exactly that). It is
refused even when the caller sent a complete window: the id is a reference that must resolve, a typo must not be
stored for ever, and accepting an unverified id would make "the copy is behind" and "the id is wrong"
indistinguishable. The alternative of accepting the plan with the legacy fallback was rejected: it would store a
window nobody owns and never reconcile it. (PUT takes no `Idempotency-Key`, so the class matters to automation
that wraps the call with one, and to the fleet's retry guidance.)

A cancelled shift, a tombstone included, is **409 `scheduled-shift-cancelled`**, class FINAL: a cancel is
terminal (the producer's ADR 0009), state that only moves one way, so the identical request is refused while the
shift stays cancelled. (The copy applies the one version rule: if the producer ever re-opened a shift under a higher
version the refusal would end with it; "final" is the class of a state that moves one way, not a promise stronger
than the code.) It is refused whatever else the caller sent.

A shift of another site than the plan's is **422 `scheduled-shift-site-mismatch`**, class FINAL: the id resolves,
and it still must not give a site the hours of another one (a typo that resolves is worse than one that does not:
it stores the wrong answer and feeds it to the capacity constraint). A shift never changes its site, so a retry
cannot succeed; only the id of a shift of the plan's site can. It is checked before the cancel (another site's
cancel is not this site's business) and whatever else the caller sent. `scheduled-shift-window-unrepresentable` is RETRYABLE (a reschedule
changes the window it is computed from). The four rows are in the class table of ADR 0026, which a test holds
equal to the catalogue.

### 7. The read model and the event

`LabourPlan` responses gain two optional fields, `scheduled_shift_id` and `window_source`, present exactly when
the plan names a shift (`caller` or `scheduled-shift`); a plan that names none answers byte for byte as before.
`LabourPlanCommitted` gains the optional `scheduled_shift_id`, ADDITIVE to the v1 type and omitted entirely
(never null, never empty) when the plan names none, so every existing golden stays byte-identical and no `.v2`
is needed (the type's version policy, ADR 0006: only a breaking payload change is a new type). It is the same
payload on the integration and the analytics topic. workforce-scheduling consumes this event next; the plan's
`window_source` is not published (a consumer needs the shift key, and the window itself is already in
`shift_start` and `hours`). The consumed channel is documented in `apis/asyncapi.yaml`, and its self-pin under `testdata/` is a verbatim copy of that file as it stands on develop
(`internal/adapters/inbound/kafka/testdata/warehouse-planning.asyncapi.yaml`, refreshed once this change merged,
because the gate compares a pin with the producer's develop and a producer cannot equal itself before it
merges), with the producer's own examples. The producer's AsyncAPI is pinned verbatim in
`contracts/pinned.json` (`internal/adapters/inbound/kafka/testdata/workforce-scheduling.asyncapi.yaml`, AsyncAPI
3.0: its channel is found by `address`; refreshed from its develop after it added the `WorkRulePolicyChanged` work
rule event and the roster events `schedule.SchedulePublished`, `schedule.AssociateScheduled` and
`schedule.AssociateUnscheduled` (its ADR 0013, keyed `<site>/<from>/<to>[/<associate_id>]`), the coverage event
`coverage.CoverageGapDetected`, the evaluated coverage event `coverage.CoverageEvaluated` (its ADR 0023: coverage is
that service's concern, so this one does not read it), the adherence event `adherence.ScheduleAdherenceMissed`, the
time off event `timeoff.TimeOffApproved` and the flex offer events `flexoffer.FlexOfferOpened`,
`flexoffer.FlexOfferAccepted` and `flexoffer.FlexOfferClosed`, and the optional `regular_shift_minutes` that
`WorkRulePolicyChanged` gained, which this consumer does not consume and ignores like the associate
`Qualification*` events, pinned by the producer's own examples
through the real consumer; a channel guard test fails when a type documented on the channel is neither consumed
nor named as deliberately ignored); its examples are the golden fixtures of the consumer contract tests and
of the integration test on real Kafka.

### 8. The labor consumer: which code paths changed

The consumer of `ShiftPlanCommitted` keeps deriving `[event time, event time + planned_hours)` when it can do
nothing better. It now asks, in the claim's unit of work, for the labour plan of the line's
`(site, shift_id, path_id)`; when that plan names a `scheduled_shift_id` and the copy holds the shift NOT
cancelled and of the plan's site, the LABOR constraint's window is the shift's `[starts_at, ends_at)` instead. The
copy is read live (not the plan's snapshot), so a reschedule moves the window of the next line. **Caller wins
everywhere**: when the plan's `window_source` is `caller` the constraint follows the plan's OWN stored window,
whatever the shift says or becomes (rescheduled, cancelled), so the plan's heads and hours and the constraint
describe one window. A read failure is transient: the
message is retried, never swallowed.

Changed: `LaborCapacityConsumer` (window of the registered LABOR constraint), `CommitLabourPlan` (the shift
window), the labour plan request and response, the `LabourPlanCommitted` payload, the composition root.
NOT changed: the constraint's quantity (`planned_heads x planned_rate` per hour), its unit and period, the
committed-heads and drift trigger of the same message, every other consumer's window rule (dock appointments,
task completions, orders), `ProcessCapacity` itself, the station and path capacity reads, the MCP and A2A
surfaces. The old behaviour is the fallback whenever no scheduled shift exists for the plan: no plan, a plan
that names none, an unknown shift, one of another site (a plan stored before the site check), a cancelled one, a line without a
`shift_id`.

### 9. Observability and operation

The consumer counts every message by outcome on `warehouse_planning.scheduled_shifts.messages`: `applied`,
`duplicate`, `stale`, `tombstoned` (a cancel stored with no schedule), `poison`. The window disagreement counter
is above. The repository has no last-applied gauge pattern, so none is added. `/readyz` is unchanged (Postgres
and a Kafka broker). The consumer is always on, like the others.

Deploying needs, in this order: the topic `warehouse.workforce-scheduling.events` must exist (a group consumer
that starts before its topic exists is never assigned its partitions), the infrastructure values pin
`scheduledShift.consumerGroup` (the chart default keeps rendering until they do), then this release; the
environment variable is required, so a deployment without it refuses to boot, naming it.

- **The topic must pre-exist with 8 partitions** (the producer's ADR 0009): the fleet allows broker auto-creation,
  and a consumer that starts first could auto-create it with the broker's default partition count. Add it to the
  infrastructure pre-flight (warehouse-infra), not only to this repository's text.
- **Retention.** A fresh group starts at the earliest retained message and rebuilds the copy from the topic. If the
  topic's retention is shorter than the horizon a plan looks ahead, shifts outside it stay unknown (the retryable 422)
  until the producer republishes them.
- **Dead letters are safe to replay.** After five transient failures a message is parked on
  `warehouse.workforce-scheduling.events.dlq` and the copy stays behind on that shift. Replaying it later is safe: the
  claim is rolled back on any failure (nothing was recorded), the version guard makes the order irrelevant, and a
  stale replay is a counted no-op. Alert on that topic having messages.
## Consequences

- One owner of the window: a plan that names a shift follows the calendar, a night over a clock change is its
  real length, and a reschedule reaches the LABOR constraint without anybody retyping a time.
- A plan is a snapshot of the window it was committed with. Operators who need a plan to follow a reschedule
  commit it again (the same request); a read-time join was rejected because the plan's version, its event and
  the forecast derivation must describe one window.
- The copy can be behind: the retryable 422 is the price, and the remedy is to retry.
- A new required environment variable and a topic that must pre-exist.
- Stored `hours` for the 42 windows in 960 that need the neighbouring double differ from the decimal quotient in
  the sixteenth digit; they are the doubles that reach the shift's end.

## Alternatives rejected

- **Call workforce-scheduling's REST at commit time.** Forbidden by hard rule 5 and by the producer's own rules.
- **Accept an unknown shift and fall back to the caller's window.** Stores a reference nobody verified and a
  window nobody owns.
- **Round `hours` to a quarter or to the second.** A silent truncation: the plan would plan over a window the
  shift does not have.
- **Follow the shift live in every read of a plan.** The plan's version, its event and its derived heads would
  describe different windows depending on when they are read.
- **Treat a higher `ShiftScheduled` after a cancel as an error.** The producer says it cannot happen; the one
  rule of the copy (a higher version wins) needs no exception for it.
