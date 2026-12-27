---
paths:
  - "internal/adapters/inbound/http/**"
  - "apis/openapi*.yaml"
  - "apis/openapi/**"
---

# REST API (inbound adapter)

Routes are wired in `NewRouter` (`internal/adapters/inbound/http/process_capacity_handler.go`);
the worked recipe for adding one is `.claude/skills/how-to-add-a-rest-endpoint/SKILL.md`.
The fleet `Idempotency-Key` middleware is implemented (REST guideline
cutover): EVERY POST is keyed — the key is GLOBAL (looked up alone,
fingerprint = method + path + body hash), a missing key is 400
`idempotency-key-required`, an invalid key 400 `idempotency-key-invalid`,
key reuse with another request 409 `idempotency-key-reused`, and replays
carry `Idempotency-Replayed: true`. Every problem type has one replay class
(ADR 0026): FINAL/OUTCOME refusals and 2xx answers are stored and replayed; a
RETRYABLE refusal (version-conflict, process-path-not-found, ...) is not
stored and releases the key, so the retry executes again.

Phase 1 (current):

- `POST /process-capacities`  -> `RegisterProcessCapacityConstraint`
- `GET  /process-capacities`  -> `GetEffectiveProcessCapacity`

Phase 2 (current):

- `POST /process-paths`              -> `RegisterProcessPath`
- `GET /process-paths/{id}/capacity` -> `GetProcessPathCapacity`

Phase 4 (current):

- `POST /capacity-plans`             -> `CreateCapacityPlan`
- `POST /capacity-plans/{id}/publications`-> `PublishCapacityPlan` (keyed)
- `GET  /capacity-plans/{id}`        -> direct repository read

Station capacity (current, docs/adr/0002):

- `PUT /station-standards/{location}/{process_type}` -> `DeclareStationStandard`
- `GET /station-standards?location=`                 -> direct repository read
- `GET /storage-capacity?location=`                  -> `GetStorageCapacity`
- `GET /demand?location=&window_start=&window_end=`  -> `GetExpectedDemand` (docs/adr/0004)

Kept in sync with `apis/openapi.yaml` as each endpoint ships (the
`docs-api-drift` CI job fails if generated docs disagree with the spec).

Console remote list reads (current; REST only, **no MCP tools**: the MCP tool
surface is capped by `internal/adapters/inbound/mcp/governance_test.go` and is
unchanged):

- `GET /process-paths`                     -> `ListProcessPaths`
- `GET /capacity-plans?location=&limit=`   -> `ListCapacityPlans`

Requirement side (docs/adr/0023; REST only, **no MCP tool and no A2A skill**, decision 7):

- `PUT /workload-forecasts/{site_id}/{path_id}`            -> `ReceiveWorkloadForecast` (201 new, 200 replaced or unchanged; no Idempotency-Key)
- `GET /workload-forecasts/{site_id}/{path_id}`            -> `GetWorkloadForecast`
- `PUT /labour-plans/{site_id}/{shift_id}/{path_id}`       -> `CommitLabourPlan` (omitted planned_heads derived from the stored forecast in [shift_start, shift_start + hours), else 422 missing-planned-heads; an optional `scheduled_shift_id` fills an omitted shift_start/hours from the local copy of workforce-scheduling's shift, the caller's value always wins, response header `Window-Source`: 422 scheduled-shift-unknown (retryable), 422 scheduled-shift-window-unrepresentable, 422 scheduled-shift-site-mismatch (final: the shift is of another site; the legacy shift_id is not compared with the shift's code), 409 scheduled-shift-cancelled; an empty id is absent; ADR 0029)
- `GET /labour-plans/{site_id}/{shift_id}/{path_id}`       -> `GetLabourPlan`
- `GET /labour-plans?site_id=&shift_id=&limit=&cursor=`    -> `ListLabourPlans` (both filters required)

A version conflict on save is retried once, then answered `409 version-conflict`. The station
warning (a tally that knows at least one but fewer stations than `installed_stations`; zero is
no data) is computed on every read and never stored.

## Conventions

- Error shape: RFC 7807 `application/problem+json`, matching the rest of
  the fleet.
- A NUL (U+0000) in the path, the query or a body is a client error, never a
  Postgres 500 (`rejectNUL`, ADR 0016): path -> `404 resource-not-found`, body
  -> `400 malformed-request-body`, query -> `400 malformed-request-query`.
- `GET /healthz` is liveness. `GET /readyz` is `200 {"status":"ready"}` only
  while Postgres answers a ping and a Kafka broker answers a metadata request
  (no topic is required); otherwise `503` `application/problem+json`
  `dependency-unavailable` (`detail`: `not ready: postgres` / `kafka`), or
  `503 {"status":"not_ready"}` while draining for shutdown.
- Auth: none. This fleet's REST+MCP auth was deliberately reverted
  2026-09-11 and stays unauthenticated pending a fresh fleet-wide
  decision. `internal/architecture/fitness_test.go`'s
  `TestNoAuthMiddlewareReintroduced` fails CI if auth middleware is
  reintroduced here.

## `POST /process-paths` request/response shape

Declares a ProcessPath (id/name/ordered, non-empty steps). There is no
event-driven sync from process-path-management (deliberately: its ProcessPath
carries no physical step sequence, ADR 0001 Addendum, 2026-10-03), so this
context owns its own ProcessPath and this endpoint is the only way a
ProcessPath becomes known to this service.

```json
// request
{ "id": "pick-rebin-pack", "name": "Pick-Rebin-Pack", "steps": ["PICK", "REBIN", "PACK"] }
// 201 response
{ "id": "pick-rebin-pack", "name": "Pick-Rebin-Pack", "steps": ["PICK", "REBIN", "PACK"] }
```

422 (`application/problem+json`) if `steps` is empty.

Persistence: the path is stored in Postgres (`process_paths`, migration
`0004`; `steps` is a `text[]` column, which keeps step ORDER) and survives a
restart (`DATABASE_URL` is required; the in-memory repo is a test double only).
Re-registering an existing `id` replaces name and steps wholesale.

### `GET /process-paths`

Lists every registered ProcessPath (the console remote's path picker; there is
no other way to discover a path id). Ordered by `id`; `steps` keep their
declared order. `200` with an empty list when none is registered, never an
error and never `null`:

```json
{ "process_paths": [ { "id": "pick-rebin-pack", "name": "Pick-Rebin-Pack", "steps": ["PICK", "REBIN", "PACK"] } ] }
```

Read through the separate `ports.ProcessPathLister` (implemented by the memory
and Postgres repos next to `ProcessPathRepository`, which is deliberately not
widened: test fakes of that interface exist). The route is registered only when
`Server.ListProcessPaths` is wired (always in `cmd/api`).

## `GET /process-paths/{id}/capacity` request/response shape

Query parameters:

- `location` (required) -- the warehouse location every step's
  ProcessCapacity is looked up under.
- `window_start` / `window_end` (required, RFC3339) -- the planning window.
  A step's registered ProcessCapacity window applies when it COVERS
  `[window_start, window_end)` (`window_start <= requested start` AND
  `window_end >= requested end`; docs/adr/0003). `window_end` must be after
  `window_start` (`400 invalid-capacity-window` otherwise).
- `units_per_order` / `packages_per_order` (both optional, numbers) --
  the WorkloadProfile's conversion factors, carried directly on the
  request. PHASE 2 SIMPLIFICATION: there is no dedicated WorkloadProfile
  persistence yet -- a later phase will load a warehouse's profile from
  its own store instead of requiring the caller to pass it on every
  request. Only the factor(s) the path's steps actually need have to be
  supplied.

```json
// 200 response
{ "normalized_rate": 1000, "normalized_unit": "ORDER", "bottleneck_step": "REBIN" }
```

Capacity is composed at READ time (see "Station capacity" below): per step
the candidates are the constraints of the ProcessCapacity aggregates of
(process, location) whose window COVERS the requested window (per constraint
type the aggregate with the latest window start wins, tie: the narrower
window; ADR 0003) plus a DERIVED STATION constraint (stations
tallied across the site's zones x the declared StationStandard); every
candidate is normalized to ORDER/hour before the minimum is taken. Two
ADDITIVE response fields describe the composition:

```json
{ "normalized_rate": 1800, "normalized_unit": "ORDER", "bottleneck_step": "PACK",
  "step_breakdown": [
    { "step": "PICK",  "normalized_rate": 3200, "binding_constraint": "LABOR" },
    { "step": "REBIN", "normalized_rate": 2400, "binding_constraint": "LABOR" },
    { "step": "PACK",  "normalized_rate": 1800, "binding_constraint": "STATION" } ],
  "warnings": [] }
```

`step_breakdown[].normalized_rate` is ORDER per HOUR; `warnings` is always an
array (never null) -- one entry per step that has stations tallied but no
declared standard (that step then uses its registered constraints only).

Errors (`application/problem+json`):

- `404 process-path-not-found` -- no ProcessPath registered under `{id}`.
- `422 missing-step-capacity` -- a path step has neither a ProcessCapacity
  whose window covers `location`/the window nor a derived STATION constraint
  (the detail names the step, location and window).
- `422 non-positive-conversion-factor` / `422 missing-conversion-factor` /
  `422 unsupported-normalization-unit` / `422 rate-not-finite` -- a
  WorkloadProfile/normalization problem (bad factor, a needed factor never
  supplied, a step's native unit this phase cannot normalize to ORDER, or a
  derived rate that overflows float64: a factor below about 1e-300, a huge
  quantity, a huge station product, or on `GET /capacity-plans/{id}/variance`
  a tiny `tasks_per_order`; MCP and A2A answer the same slug).
- `400` -- `invalid-capacity-window` (`window_end` not after `window_start`;
  new with ADR 0003 -- before, an inverted window was a `422` miss) or a
  malformed `window_start`/`window_end`/`units_per_order`/
  `packages_per_order`.

## `POST /capacity-plans` request/response shape

Evaluates a ProcessPath against the demand assigned to a location and window
and stores a DRAFT plan. `site_id` is REQUIRED (ADR 0012): the canonical site
(a facility-layout Site `site_code`) the plan is scoped to — a stated planning
fact, never inferred from `warehouse_id` or `location`; blank/absent is 422
`missing-required-field`. The response carries it back additively (empty for
plans stored before migration `0008`). `assigned_demand` (orders) is OPTIONAL since ADR 0004:
present (even `0`) it is used as stated and ALWAYS wins; omitted it defaults to
the orders order-management expects at `(location, window)` from the local read
model (`GET /demand`; no live cross-context call). The WorkloadProfile factors
still travel in the body (no WorkloadProfile persistence yet). The factor
validation is exactly Phase 2's path-capacity endpoint. Every step's
ProcessCapacity is resolved by window COVERAGE, as in the path-capacity
endpoint (docs/adr/0003): a registered window applies when it covers
`[window_start, window_end)`. The plan stores the REQUESTED window, and
`capacity_over_window` / `shortage` are computed from its length.

```json
// request
{ "warehouse_id": "WH-1", "site_id": "SIM1", "location": "PATH-ZONE-A",
  "window_start": "2026-10-05T08:00:00Z", "window_end": "2026-10-05T16:00:00Z",
  "path_id": "pick-rebin-pack", "assigned_demand": 12000,
  "units_per_order": 2.5, "packages_per_order": 1 }
// 201 response
{ "id": "<uuid>", "warehouse_id": "WH-1", "site_id": "SIM1", "location": "PATH-ZONE-A",
  "window_start": "2026-10-05T08:00:00Z", "window_end": "2026-10-05T16:00:00Z",
  "path_id": "pick-rebin-pack", "assigned_demand": 12000, "status": "DRAFT",
  "path_capacity": 1000, "bottleneck_step": "REBIN",
  "capacity_over_window": 8000, "shortage": 4000, "created_at": "...",
  "bottleneck_constraint": "LABOR", "warnings": [], "demand_source": "request" }
```

`demand_source` (additive, ADR 0004) is `"request"` when `assigned_demand` was
stated (also every plan created before migration `0006`) or `"orders"` when it
was omitted and defaulted from the order-management read model; in the latter
case `assigned_demand` is the number of orders expected in the window. It is
stored with the plan and returned by GET and publish too; the published
CloudEvents payloads do not carry it.

`path_capacity` is ORDER per HOUR; `capacity_over_window` and `shortage` are
orders. The plan uses the same read-time composition as the path capacity, so
`bottleneck_constraint` (additive; the constraint type binding the bottleneck
step, e.g. `LABOR` or `STATION`) can be `STATION`, and `warnings` (additive,
never null) carries the composition warnings. Both are stored with the plan
(migration `0005`; empty for plans created before it) and returned by GET and
publish too. The published CloudEvents payloads do not carry them. `GET /capacity-plans/{id}` returns the same body (200 / 404);
`POST /capacity-plans/{id}/publications` returns it with `status: "PUBLISHED"` and
`published_at` (200).

Errors (`application/problem+json`):

- `400 malformed-json` / `malformed-window-start` / `malformed-window-end` /
  `invalid-capacity-window` (end not after start).
- `404 process-path-not-found` (create), `404 capacity-plan-not-found`
  (publish, get).
- `409 capacity-plan-already-published` (publish twice; nothing is queued).
- `409 capacity-plan-superseded` (publish a SUPERSEDED plan; nothing is queued).
- `409 version-conflict` (a concurrent publish of the same site, location, path and window won twice).
- `422 missing-step-capacity`, `non-positive-conversion-factor`,
  `missing-conversion-factor`, `unsupported-normalization-unit` (as Phase 2),
  plus `negative-assigned-demand`, `missing-assigned-demand` (field absent AND
  the demand read model has no order for the location and window -- byte-identical
  to the pre-ADR-0004 answer; never silently zero) and `missing-required-field` (blank `warehouse_id`,
  `location` or `path_id`).

Create and publish each queue their CloudEvents in the transactional outbox in
the same database transaction as the plan (see `integration-events.md`): each
event as two rows, on the integration topic and on the analytics topic (ADR 0005).

### Analytics reports (`cmd/planning-reports`, `:8092`, NOT this router)

Three read-only reports live in a SEPARATE binary over the analytical database
(`ANALYTICS_DATABASE_URL`), never in `inboundhttp.NewRouter`:
`GET /reports/bottleneck-frequency`, `GET /reports/shortage-trend`,
`GET /reports/plan-throughput`, `GET /reports/freshness` (the projection lag), plus `GET /healthz`. Optional `from` / `to`
(RFC 3339; from inclusive, to exclusive; default the 30 days ending now; max 366
days; bad range -> `400 invalid-report-range`); failures are
`500 report-store-error` (cause not echoed); empty results are empty arrays. No
auth, no write routes (405). Handler: `inboundhttp.NewReportsRouter`; contract:
`apis/openapi.yaml` (tag `reports`) and ADR 0005.

### `GET /capacity-plans?location=&limit=`

The most recently created plans, newest first (`created_at` descending, ties by
`id` descending), each item exactly the `GET /capacity-plans/{id}` shape:

```json
{ "items": [ { "id": "...", "status": "DRAFT", "...": "..." } ], "nextCursor": "..." }
```

- `location` (optional): restrict to one location (repeat it on every page
  request); omitted = every location.
- `limit` (optional): default **100**, max **500**. Anything that is not a
  single integer from 1 to 500 (`0`, `501`, `-1`, `abc`, `1.5`, a repeated
  `limit`) is `400 invalid-limit`; it is never clamped. `cursor` is the opaque
  `nextCursor` of the previous page (`400 invalid-cursor` when it is not);
  `nextCursor` is absent on the last page. A parameter the collection does not
  declare is `400 unknown-query-parameter` (all `application/problem+json`;
  `internal/adapters/inbound/http/pagination.go`, `http/page/page.go`).
- `200` with `"items": []` when nothing matches (never `null`).
- Read through `ports.CapacityPlanLister.ListRecent` (memory + Postgres repos;
  `CapacityPlanRepository` itself is not widened, test fakes embed it). It never
  locks a row. No dedicated index: the table is small and `(location,
  created_at)` is a plain scan + sort; add one in a migration if it grows.
  Registered only when `Server.ListCapacityPlans` is wired (always in `cmd/api`).

## Station capacity (docs/adr/0002)

A station COUNT (tallied from facility-layout) has no throughput; the
operator declares the throughput of ONE station and the service composes
`count x standard` with LABOR at read time. A planning `location` is a
site/building code; the zones of a site are the tally zones whose id starts
with `<location>-` (zone id first segment = SiteCode = building id).

### `PUT /station-standards/{location}/{process_type}`

```json
// request
{ "quantity": 180, "unit": "PACKAGE", "period_seconds": 3600 }
// 201 (new) / 200 (replaced)
{ "location": "SIM1", "process_type": "PACK", "quantity": 180, "unit": "PACKAGE", "period_seconds": 3600 }
```

`unit` is the process's natural unit: `UNIT`, `PACKAGE` or `ORDER`.
`422 application/problem+json` for `non-positive-station-standard` (zero
quantity), `negative-quantity`, `non-positive-period`,
`unsupported-normalization-unit` (LINE or unknown); `400 malformed-json`.
Persisted in `station_standards` (migration `0005`).

### `GET /station-standards?location=`

`200 { "location": "SIM1", "standards": [ {...same shape as above...} ] }`,
ordered by location then process type; `location` is optional (omitted =
every standard, and the `location` field is omitted too). Empty list, never an
error.

### `GET /storage-capacity?location=`

The READ MODEL of a site -- not a throughput, and with no "consumed" figure
(stock is never read from inventory-storage):

```json
{ "location": "SIM1",
  "storage_positions": [ { "zone_id": "SIM1-STOR-AMB", "location_type": "SimShelf", "positions": 24 } ],
  "stations":          [ { "zone_id": "SIM1-OPS-WC",   "activity": "PACK",          "stations": 11 } ] }
```

`200` with empty lists when nothing is tallied; `400 missing-location` when
`location` is absent. Zero-count buckets are omitted.

## Expected demand (docs/adr/0004)

### `GET /demand?location=&window_start=&window_end=`

The orders order-management has promised at a site for a window, from the LOCAL
read model built from its published `OrderAllocated` / `OrderPartiallyAllocated`
events (never a live call). All three query parameters are required; the window
is half-open `[window_start, window_end)`.

```json
{ "location": "SIM1", "window_start": "2026-10-05T08:00:00Z", "window_end": "2026-10-05T16:00:00Z",
  "orders": 3, "released_lines": 6, "source": "order-management", "as_of": "2026-10-04T09:15:30Z" }
```

- `orders`: distinct orders whose promise cutoff is `>= window_start` and
  `< window_end` (a cutoff exactly at the start counts, exactly at the end does
  not). One order id is one count, at its latest event's cutoff.
- `released_lines`: lines released by those orders' latest allocation pass. NOT
  units -- the events carry no quantities.
- `as_of`: `time` of the newest order event the site's model reflects (null when
  none). `200` with `orders: 0` and `as_of: null` when nothing is known: that is
  *no data*, and `POST /capacity-plans` never turns it into a zero-demand plan.
- A consumed order is attributed to its event's `site_id`, or to the fallback
  site `DEMAND_SITE_ID` when it carries none (ADR 0021). Cancellations are not netted.
- `400 missing-location` / `malformed-window-start` / `malformed-window-end` /
  `invalid-capacity-window`. The route exists only when the demand read model is
  wired (always in `cmd/api`); it reads the table even when the consumer is off.

- A static sub-resource read under a collection (e.g. `GET /capacity-plans/comparisons`) is registered beside `/{id}`; chi matches the static segment first, so the word is never read as an id. A handler test pins that it never reaches `GET /{id}`.
- A read that answers from stored aggregates only (comparisons) must not recompute: it returns the figures as stored, so it is reproducible, and carries `x-pagination-exempt: view` when it returns a bounded set (2..5 items).

## Shift projection (ADR 0031)

`GET /sites/{siteId}/shift-projection`: 200 with `paths: []` when nothing is known; 503
`shift-projection-unavailable` when the store cannot be read.
