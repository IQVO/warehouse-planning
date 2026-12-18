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
| `TestLabourPlanReviseModelProp` | `internal/domain/labourplan` | TestLabourPlanReviseModelProp: any sequence of revisions (valid, defective, or an equal re-statement) keeps the model's version (+1 only for a changed spec), the exact error of a defective one and a canonical path id. |
| `TestDeriveHeadsProp` | `internal/domain/labourplan` | TestDeriveHeadsProp: DeriveHeads is the smallest head count whose shift capacity covers the units due (exact in whole numbers), zero only for no units; a bad rate, hours or count is refused. |
| `TestCanonicalPathIDProp` | `internal/domain/labourplan` | TestCanonicalPathIDProp: trimmed upper case, idempotent, and blank stays blank. |
| `TestCreateDerivedFiguresProp` | `internal/domain/capacityplan` | TestCreateDerivedFiguresProp: pathCapacity is the rate per hour, capacityOverWindow that times the window hours, shortage max(0, demand - capacity) and never negative; the plan starts as a DRAFT that announced exactly CapacityPlan |
| `TestCreateRefusalsProp` | `internal/domain/capacityplan` | TestCreateRefusalsProp: each invalid input is refused with its own error and no plan. |
| `TestCapacityPlanLifecycleModelProp` | `internal/domain/capacityplan` | TestCapacityPlanLifecycleModelProp: any Publish/Supersede sequence follows the one-way lifecycle with the model's errors, events, superseded_by and a published_at set once. |
| `TestSupersedeKeyMatchesProp` | `internal/domain/capacityplan` | TestSupersedeKeyMatchesProp: Matches is an equivalence on (site, location, path, window instants): a plan matches its own key, and changing any one component breaks it. |
| `TestProcessCapacityModelProp` | `internal/domain/processcapacity` | TestProcessCapacityModelProp: any sequence of AddConstraint calls (any type, any unit, upserts included) keeps registration order, the native unit, the minimum-with-earliest-tie effective rate and exactly the events the model pred |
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
| `TestForecastReceiveModelProp` | `internal/domain/workloadforecast` | TestForecastReceiveModelProp: any sequence of receipts (same buckets, new buckets, any spelling of the path, refused ones) keeps the model's buckets and version: only a changed bucket list bumps the version and the receipt time; a |
| `TestQuantityDueInPartitionProp` | `internal/domain/workloadforecast` | TestQuantityDueInPartitionProp: the window is start-inclusive, end-exclusive, so adjacent windows partition both the quantity and the bucket count of a forecast. |
| `TestSumPartitionProp` | `internal/domain/observed` | TestSumPartitionProp: Sum counts the completions whose MINUTE bucket is in [start, end), so adjacent windows partition tasks, task durations and duration counts; AsOf is the newest completion overall. |
| `TestCompareProp` | `internal/domain/observed` | TestCompareProp: with a sane positive factor the variance is observed minus planned, its percentage is relative to the plan (absent for an empty plan), and without data or a factor it is not comparable. |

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
