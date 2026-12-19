# Property-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md`. Run: `make prop` (rapid, 1000 checks), `make fuzz-smoke` (every `Fuzz*`, 10s each).

## Fuzz targets (Go native fuzzing)

| Target | Package | Contract |
|---|---|---|
| `FuzzDecodeStrictAcceptsOnlyOneJSONValue` | `internal/adapters/inbound/a2a` | FuzzDecodeStrictAcceptsOnlyOneJSONValue: any bytes either decode or are rejected; an accepted document is one JSON value (trailing data, including a stray closing bracket, is never accepted), or empty (documented: an absent docume |
| `FuzzSkillArguments` | `internal/adapters/inbound/a2a` | FuzzSkillArguments: arbitrary argument bytes for either skill, against in-memory use cases seeded with the section-43 path, never panic, never end in a 5xx problem (every rejection of caller input is a 4xx business answer) and the |
| `FuzzParseWindow` | `internal/adapters/inbound/a2a` | FuzzParseWindow: any pair of bounds never panics; a pair is accepted exactly when both are RFC 3339 timestamps (and then parsed as such, start and end not mixed up); a refusal is a 400. |
| `FuzzRequireArgs` | `internal/adapters/inbound/a2a` | FuzzRequireArgs: a problem is answered exactly when some argument is blank (empty or whitespace only). |
| `FuzzToolArguments` | `internal/adapters/inbound/mcp` | FuzzToolArguments: any JSON object as the arguments of any tool, against in-memory use cases seeded with the section-43 path, never panics and always comes back as a tool result: a transport/protocol error means the server mishand |
| `FuzzContainsNULAgreesWithJSONStrings` | `internal/adapters/inbound/http` | FuzzContainsNULAgreesWithJSONStrings: containsNUL never panics on any bytes, and for a JSON string it agrees with the string itself (raw NUL byte or the \u0000 escape found; an escaped backslash followed by "u0000" is not a NUL). |
| `FuzzDecodeCursor` | `internal/adapters/inbound/http/page` | FuzzDecodeCursor: any string is either rejected with ErrInvalidCursor or decodes to a position with a non-empty id that re-encodes to a cursor decoding to the same position. |
| `FuzzLimitAndCursorQuery` | `internal/adapters/inbound/http/page` | FuzzLimitAndCursorQuery: any raw query string never panics the query readers, and Limit only ever returns a value inside 1..MaxLimit. |
| `FuzzConsumersHandleEventData` | `internal/adapters/inbound/kafka` | FuzzConsumersHandleEventData: a well-formed CloudEvents 1.0 envelope around ANY data payload never panics a consumer, and the outcome is nil or classified poison (never a transient error, which would be retried). |
| `FuzzConsumersHandleRawMessage` | `internal/adapters/inbound/kafka` | FuzzConsumersHandleRawMessage: any bytes on the topic never panic a consumer, and the outcome is nil or classified poison. |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestCursorRoundTripProp` | `internal/adapters/inbound/http/page` | TestCursorRoundTripProp: Decode(Encode(p)) == p for every position with a non-empty id. |
| `TestPagesConcatenateToTheFullListProp` | `internal/adapters/inbound/http/page` | TestPagesConcatenateToTheFullListProp: walking a keyset-ordered collection page by page returns every row once, in order, never more than `limit` per page, and ends on a page without a cursor. |
| `TestLimitProp` | `internal/adapters/inbound/http/page` | TestLimitProp: Limit accepts exactly the integers 1..MaxLimit and rejects everything else. |
| `TestResolveProp` | `internal/domain/laborstandard` | TestResolveProp: Resolve returns an applicable standard that no other applicable one outranks, reports none exactly when none applies, and does not depend on the order of the candidates. |
| `TestNewValidationProp` | `internal/domain/laborstandard` | TestNewValidationProp: a standard is built exactly when its required fields are present, its seconds are positive, its travel component is not negative and its handling unit is known. |
| `TestLabourPlanReviseModelProp` (+ `...Coverage`) | `internal/domain/labourplan` | Model-based (wave 2): any sequence of revisions (changed, an equal re-statement in any path spelling, or exactly one broken rule incl. another shift, the MaxCount bounds and a non-finite throughput) keeps the model's figures and version, raises the full `LabourPlanCommitted` only for a change, refuses each defect with its error and no change; every state survives `Rehydrate`. |
| `TestDriftRaiseReplayProp` | `internal/domain/labourplan` | A stream of commitments raises a drift exactly when it is non-zero and differs from the previous one; the event carries plan, commitment, difference and the canonical path id. |
| `TestDeriveHeadsProp` | `internal/domain/labourplan` | TestDeriveHeadsProp: DeriveHeads is the smallest head count whose shift capacity covers the units due (exact in whole numbers), zero only for no units; a bad rate, hours or count is refused. |
| `TestCanonicalPathIDProp` | `internal/domain/labourplan` | TestCanonicalPathIDProp: trimmed upper case, idempotent, and blank stays blank. |
| `TestCreateDerivedFiguresProp` | `internal/domain/capacityplan` | TestCreateDerivedFiguresProp: pathCapacity is the rate per hour, capacityOverWindow that times the window hours, shortage max(0, demand - capacity) and never negative; the plan starts as a DRAFT that announced exactly CapacityPlan |
| `TestCreateRefusalsProp` | `internal/domain/capacityplan` | TestCreateRefusalsProp: each invalid input is refused with its own error and no plan. |
| `TestCapacityPlanLifecycleModelProp` (+ `...Coverage`) | `internal/domain/capacityplan` | Model-based (wave 2): any Publish/Supersede sequence (legal and illegal, blank and self supersede) follows the one-way model lifecycle with its exact errors; a refusal changes and raises nothing; `PullEvents` hands over exactly the model's events with every payload field (demand drawn at capacity-1/capacity/capacity+1); figures and published_at never move; `Rehydrate(snapshot)` round-trips. |
| `TestSupersedeKeyMatchesProp` | `internal/domain/capacityplan` | TestSupersedeKeyMatchesProp: Matches is an equivalence on (site, location, path, window instants): a plan matches its own key, and changing any one component breaks it. |
| `TestProcessCapacityModelProp` (+ `...Coverage`) | `internal/domain/processcapacity` | Model-based (wave 2): any AddConstraint sequence (any type, upserts, ties around the binding rate, a unit other than the native one) keeps the model's order, native unit and minimum-earliest-tie effective rate; a unit mismatch changes nothing; `PullEvents` hands over exactly the model's `ProcessCapacityRegistered` / `ProcessCapacityChanged` events with payloads, once; `Rehydrate` round-trips. |
| `TestEffectiveRateMixedPeriodsProp` | `internal/domain/processcapacity` | TestEffectiveRateMixedPeriodsProp: with constraints over different periods the effective rate is the smallest per-second throughput (compared by cross-multiplication, exact in integers). |
| `TestNormalizeToOrderRateProp` | `internal/domain/processcapacity` | TestNormalizeToOrderRateProp: ORDER passes through, UNIT and PACKAGE divide by their factor over the same period (a larger factor never raises the result), LINE and an unset factor are refused. |
| `TestWorkloadProfileFactorsProp` | `internal/domain/processcapacity` | TestWorkloadProfileFactorsProp: a factor is accepted exactly when it is strictly positive. |
| `TestCapacityWindowProp` | `internal/domain/processcapacity` | TestCapacityWindowProp: a window needs end > start; Covers is containment (reflexive, transitive, antisymmetric on the instants). |
| `TestSortNewestFirstProp` | `internal/domain/processcapacity` | TestSortNewestFirstProp: the order is later start first, then the narrower window, whatever the input order, and the sort is a permutation. |
| `TestComposeProcessPathCapacityProp` | `internal/domain/processcapacity` | TestComposeProcessPathCapacityProp: the path rate is the minimum step rate and the bottleneck the earliest step producing it; a step without capacity is ErrMissingStepCapacity. |
| `TestStationStandardCapacityForProp` | `internal/domain/processcapacity` | TestStationStandardCapacityForProp: n stations deliver n times the per-station rate in the same unit and period; a negative count is refused. |
| `TestResolveOrderIndependenceProp` | `internal/domain/inbound` | TestResolveOrderIndependenceProp: the stored status, version, as-of, direction, ASN count and the demand are the same whatever order an appointment's events arrive in (docs/adr/0020), and for a BOOKED outcome so is the window. |
| `TestResolveRedeliveryProp` | `internal/domain/inbound` | TestResolveRedeliveryProp: delivering any event again, or an older one, changes nothing. |
| `TestSummarizeProp` | `internal/domain/inbound` | TestSummarizeProp: Summarize counts exactly the INBOUND BOOKED appointments whose window STARTS in [start, end); adjacent windows partition the count; AsOf is the newest as-of of any appointment. |
| `TestNewBookedValidationProp` | `internal/domain/inbound` | TestNewBookedValidationProp: a booking is built exactly when every key field is present, the direction is known, the window is non-empty, and an INBOUND booking names at least one ASN. Each field is drawn mostly valid, so every si |
| `TestForecastReceiveModelProp` (+ `...Coverage`) | `internal/domain/workloadforecast` | Model-based (wave 2): any sequence of receipts (the stored list in another zone or path spelling, reordered, nudged, fresh, or exactly one defect) keeps the model's buckets, receipt time and version; only a changed list raises the full `WorkloadForecastReceived`; each defect has its error and changes nothing; `Rehydrate` round-trips and refuses version 0. |
| `TestQuantityDueInPartitionProp` | `internal/domain/workloadforecast` | TestQuantityDueInPartitionProp: the window is start-inclusive, end-exclusive, so adjacent windows partition both the quantity and the bucket count of a forecast. |
| `TestSumPartitionProp` | `internal/domain/observed` | TestSumPartitionProp: Sum counts the completions whose MINUTE bucket is in [start, end), so adjacent windows partition tasks, task durations and duration counts; AsOf is the newest completion overall. |
| `TestCompareProp` | `internal/domain/observed` | TestCompareProp: with a sane positive factor the variance is observed minus planned, its percentage is relative to the plan (absent for an empty plan), and without data or a factor it is not comparable. |
| `TestOrderReplayLastWriterWinsProp` | `internal/domain/demand` | Replay: an order's writes applied in any order, with a redelivery, store its newest write (an equal time replaces). |
| `TestSummarizeOracleProp` | `internal/domain/demand` | Summarize equals a naive count over [start, end); adjacent windows partition orders and lines; input order does not matter; AsOf is the newest event. |
| `TestNewOrderValidationProp` | `internal/domain/demand` | An order is built exactly when id, location, both instants and a non-negative line count are present (documented error per defect); instants come back in UTC. |
| `TestNewFlowValidationProp` | `internal/domain/processflow` | A flow is built exactly when every field rule holds (documented error per defect); stage order kept, steps are the stage types, Active iff ACTIVE, UTC, the caller's slice is not shared. |
| `TestFlowVersionGuardReplayProp` | `internal/domain/processflow` | Replay: a flow's messages in any order, with a redelivery, leave the highest version stored; Supersedes is strictly greater-than. |
| `TestProcessPathConstructionProp` | `internal/domain/processpath` | Both constructors accept exactly a non-empty step list, keep id, name and order, stamp their own source, and share no slice. |
| `TestLabourStandardProp` | `internal/domain/inbound` | Validation per rule (finite, positive per appointment, non-negative per ASN, NaN refused); LabourMinutes is linear and monotonic; AverageHeads x window minutes gives the labour back, 0 for a non-positive window. |
| `TestCapacityPlanServiceModelProp` (+ `...Coverage`) | `internal/adapters/inbound/http` | Application-layer model test of the capacity-plan service; see "Model-based coverage". |

## Model-based coverage

Wave 2. Every package under `internal/domain` and the capacity-plan service, sorted into the fleet standard's
classes (A stateful aggregate, B pure policy/value, C read model/projection, D untrusted decoder, E nothing to test):

| Package | Class | What it is | Test |
|---|---|---|---|
| `capacityplan` | A | `CapacityPlan`: `Publish`, `Supersede` (DRAFT -> PUBLISHED -> SUPERSEDED, terminal) | `TestCapacityPlanLifecycleModelProp` + `...Coverage` (upgraded) |
| `processcapacity` | A (+B) | `ProcessCapacity`: `AddConstraint` (registered / changed / silent / unit mismatch); rate, window, profile and composition are B | `TestProcessCapacityModelProp` + `...Coverage` (upgraded); wave-1 B properties kept |
| `labourplan` | A (+B) | `Plan`: `Revise` (versioned, an equal re-statement is a no-op); `DeriveHeads` and the drift rule are B | `TestLabourPlanReviseModelProp` + `...Coverage` (upgraded); `TestDriftRaiseReplayProp` (new) |
| `workloadforecast` | A | `Forecast`: `Receive` (versioned replace of the bucket list) | `TestForecastReceiveModelProp` + `...Coverage` (upgraded) |
| `inbound` | C (+B) | appointment read model: the `Resolve` reducer and `Summarize`; `LabourStandard` value | wave-1 replay properties kept; `TestLabourStandardProp` (new) |
| `demand` | C | order-demand read model: last-writer-wins `Supersedes`, `Summarize` | `TestOrderReplayLastWriterWinsProp`, `TestSummarizeOracleProp`, `TestNewOrderValidationProp` (new) |
| `processflow` | C | local copy of process-path-management flows: version guard `Supersedes`, `New` | `TestFlowVersionGuardReplayProp`, `TestNewFlowValidationProp` (new) |
| `processpath` | B | immutable value object | `TestProcessPathConstructionProp` (new) |
| `laborstandard` | B | `New` validation, `Resolve` precedence | wave-1 properties kept |
| `observed` | B | `Sum`, `Compare` | wave-1 properties kept |
| `idempotency` | E | a plain `Record` struct, no logic | none (no statement to assert or mutate) |
| `pagecursor` | E | a plain `Cursor` struct, no logic | none (the cursor encoding is fuzzed in `http/page`) |
| `application/usecases` (capacity-plan service) | A (app) | `CreateCapacityPlan` + `PublishCapacityPlan` behind the Idempotency-Key middleware | `TestCapacityPlanServiceModelProp` + `...Coverage` (new) |

Shape of every class-A test: an independent model (state enum, maps, counters; never the aggregate's code), one
action per command plus illegal commands asserting `errors.Is` and an unchanged state, postconditions on every
return value and every event field (`PullEvents` compared with the model's pending list, so events accumulated over
several commands are checked too), an invariant action that also checks that `Rehydrate` of the getters gives the
same aggregate back, and a `TestXxxPropCoverage` twin (a `model_coverage_test.go` per package) asserting that every
action ran and every non-initial state and outcome (each refusal, each event kind) was reached at rapid's default 100
checks, which is what gremlins runs. Each twin ran 200 times (`-count=200`) without a miss. All use `t.Repeat`.

What the wave-1 model tests lacked: event payloads (names only, or nothing for labourplan/workloadforecast),
events accumulated across commands, several illegal commands (blank site/path, zero receipt time, an empty bucket
list, the MaxCount bounds, a non-finite throughput, a self supersede), the Restore round trip (none in capacityplan,
labourplan, workloadforecast) and any coverage assertion.

**Application layer.** The Idempotency-Key lives in the REST middleware (`http/idempotency.go`, docs/adr/0026), not
in the use cases, so the service model test drives `CreateCapacityPlan` and `PublishCapacityPlan` through the router
(`httptest.NewRecorder`, no listener) over the in-memory repositories, unit of work, idempotency store and outbox,
with the real CloudEvents encoder. The model holds each plan's status, the one PUBLISHED plan per supersede key, the
first answer per key and the expected outbox rows. Commands: keyed create (demand 7999 / 8000 / 8001 around the
8000-order capacity, a refused negative demand), keyed publish (unknown, DRAFT, PUBLISHED, SUPERSEDED target), a
retry under a used key (same status and body byte for byte, `Idempotency-Replayed: true`, no second event), a used
key with another request (409 `idempotency-key-reused`, nothing runs) and GET. The invariant decodes every outbox row
with `cloudevents.Decode` (CloudEvents 1.0) and compares type, subject, id, Kafka key and count with the model.

**Hand mutations.** 19 guards were broken with `go test -overlay` (the worktree untouched): in the four aggregates,
demand, processflow, processpath, the drift rule, the inbound labour standard, the idempotency fingerprint check and
the supersede step of `PublishCapacityPlan`. Every one failed its property with a shrunk counterexample.

## Not covered, and why

- The REST handlers (`internal/adapters/inbound/http`): only the shared decoder, NUL and page helpers are fuzzed (kit); the per-endpoint DTO decoding is covered by the handler tests.
- The A2A and MCP fuzz targets run against in-memory repositories with the section-43 path seeded; Postgres-backed behaviour is covered by the integration tests (testcontainers).
- `ProcessFlow`, `ProcessPath` and `WorkloadForecast` read-model repositories, the analytics projector replay and the outbox relay: example and integration tests only.
- Kafka consumer fuzz uses the real in-memory repositories and unit of work (they never fail), so transient-failure and rollback behaviour stays with `atomic_*_test.go` / the integration tests.

## Findings

- The A2A `decodeStrict` accepted a request with a stray closing bracket (`{}}`) because `dec.More()` is false before `}`/`]`; fixed (the second token must be EOF); `FuzzDecodeStrictAcceptsOnlyOneJSONValue` guards it.

## Observations (behaviour recorded, not changed)

- **O1. A conversion factor below ~1e-300 overflows a normalised step rate to `+Inf`, which cannot be serialised.**
  `NormalizeToOrderRate` divides a UNIT/PACKAGE rate by `unitsPerOrder` / `packagesPerOrder`; `NewCapacityRate`
  accepts `+Inf`, and `NewWorkloadProfile` only requires the factor to be `> 0`. With e.g. `packagesPerOrder: 1e-320`
  the PACK step normalises to `+Inf`, so the A2A `path_capacity` reply fails to marshal (`json: unsupported value: +Inf`)
  and the MCP `get_process_path_capacity` call fails with a protocol error (`marshaling output: json: unsupported value: +Inf`)
  instead of a 4xx business answer (the REST handler shares the use case and was not exercised). `create_capacity_plan` /
  `evaluate_capacity_plan` are not affected unless every step overflows (the `+Inf` step is never the minimum), and
  `observed.Compare` has the same shape (`tasks / tasks_per_order`). The sibling aggregate `labourplan` already rejects a
  non-finite derived value (`ErrThroughputNotFinite`), so a `processcapacity` equivalent (reject a non-finite normalised rate with a
  422, or bound the factor) is the natural fix; it is a new error class on the REST/MCP/A2A contracts, so it is left to the owner.
  The fuzz targets `FuzzSkillArguments` (A2A) and `FuzzToolArguments` (MCP) skip exactly the inputs with a factor in `(0, 1e-300)`;
  every other oracle (no 5xx / `internal-error`, no protocol error, the answer marshals) stays strict.
- **O2. Kafka consumers use two conventions for a deterministic problem, both asserted.** The order-demand and
  storage-capacity consumers log and return `nil`; the analytics consumer publishes the message to its DLQ itself and
  returns `nil`; the dock-appointment, labor-standard, observed-capacity and process-flow consumers return an error wrapping
  `errPoison` (the run loop dead-letters it at once). `FuzzConsumersHandleEventData` / `...RawMessage` therefore allow exactly
  `nil` or `isPoison(err)` for every consumer; a transient (retried) error is never legitimate with the never-failing
  in-memory repositories, so any other error fails the target.

- cloudevents.Decode tolerates member order and numbers beyond float64 inside `data` (harness-template decision 0003): the SDK failed the envelope, dropped the members after `data` or cut `data` short, so a valid event was rejected as not-a-CloudEvent. `cloudevents_order_test.go` pins it.
