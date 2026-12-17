---
id: bounded-context-canvas
title: Bounded context canvas
sidebar_label: Bounded context canvas
sidebar_position: 12
---

# Bounded context canvas

Following the ddd-crew [Bounded Context Canvas v5](https://github.com/ddd-crew/bounded-context-canvas).
Every message row below maps to a route in `NewRouter`
(`internal/adapters/inbound/http/process_capacity_handler.go`), a tool in
`internal/adapters/inbound/mcp/tools.go`, or a topic and CloudEvents type in
`internal/adapters/inbound/kafka/*_consumer.go` /
`internal/adapters/outbound/kafka/encoder.go`.

## Canvas at a glance

Two pictures of the sections below, laid out like the ddd-crew canvas:
first the inbound collaborators feeding this context (purpose, domain roles
and the business decisions it enforces), then the outbound collaborators it
calls or notifies. Arrows follow the message type: **solid blue**
commands (`cmd`), **dotted green** queries (`qry`), **thick orange** events
(`evt`); each arrow names its channel and the messages it carries. Box shapes
mark the collaborator kind: rounded = people, UI or any client; blue =
sibling bounded context; double border = external system or platform;
grey = this context's own projector, reports or dead-letter path; dashed =
published today with no consumer. Channel names on the arrows are
abbreviated (REST, MCP, Kafka, HTTP, port); the Inbound and Outbound
Communication tables carry the exact route, tool, topic and CloudEvents
type for every message.

### Inbound

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 14, "rankSpacing": 40, "padding": 6}}}%%
flowchart LR
    classDef bc fill:#fff3bf,stroke:#e67700,stroke-width:1.5px,color:#000
    classDef card fill:#fff9db,stroke:#f08c00,color:#000,text-align:left
    classDef ctx fill:#e7f5ff,stroke:#1c7ed6,color:#000
    classDef actor fill:#fff4e6,stroke:#e8590c,color:#000
    classDef ext fill:#ffe3e3,stroke:#c92a2a,color:#000
    classDef self fill:#f1f3f5,stroke:#868e96,color:#000
    classDef none fill:#f8f9fa,stroke:#adb5bd,stroke-dasharray:5 5,color:#495057
    subgraph IN["Inbound - who commands, queries or feeds it"]
        direction TB
        in0(["Operator,<br/>warehouse-console remote,<br/>analyst dashboard"]):::actor
        in1["warehouse-ops-agent"]:::ctx
        in2["workforce-management"]:::ctx
        in3["facility-layout"]:::ctx
        in4["order-management"]:::ctx
        in5["labor-performance"]:::ctx
    end
    subgraph BC["warehouse-planning - Core subdomain - WES tier"]
        direction TB
        purpose["<b>Purpose</b><br/>Answer whether this warehouse can process the demand<br/>assigned to it given its labor, location, equipment,<br/>station, conveyor and buffer constraints: hold<br/>ProcessCapacity per process, site and window, compose path<br/>capacity at read time, compare with demand in a<br/>CapacityPlan, announce shortages and bottlenecks.<br/>Own the labour requirement: the workload forecast and<br/>the shift labour plan, published for workforce-management."]:::card
        roles["<b>Domain roles</b><br/>- Analysis context (primary)<br/>- Specification context (declared constraints and standards)<br/>- Gateway / Open Host Service<br/>- Own analytics read side"]:::card
        rules["<b>Business decisions it enforces</b><br/>- A capacity number always carries a window; newest covering<br/>window wins per type<br/>- Station capacity is count x StationStandard, composed at<br/>read time, never stored<br/>- Every rate is normalized to ORDER per hour; LINE is<br/>rejected<br/>- shortage = max(0, demand - capacity over window)<br/>- A plan is published at most once; shortage and bottleneck<br/>events only at publish<br/>- planned heads never exceed installed stations; omitted<br/>heads are derived from the forecast, zero buckets is no data<br/>- a labour plan drift is surfaced, never corrected<br/>- No live cross-context lookup, ever"]:::card
        purpose ~~~ roles ~~~ rules
    end
    in0 -->|"cmd - REST or MCP<br/>Register process capacity<br/>constraint, Register process<br/>path, Create capacity plan,<br/>Publish capacity plan, Declare<br/>station standard"| BC
    in0 -.->|"qry - REST or MCP<br/>Get effective process<br/>capacity, List process paths,<br/>Get process path capacity, Get<br/>/ list capacity plans, List<br/>station standards, Get storage<br/>capacity, Get expected demand"| BC
    in0 -.->|"qry - REST (reports)<br/>Bottleneck frequency, shortage<br/>trend, plan throughput,<br/>freshness"| BC
    in1 -.->|"qry - MCP<br/>get_process_path_capacity,<br/>get_capacity_plan,<br/>list_station_standards,<br/>get_storage_capacity"| BC
    in2 ==>|"evt - Kafka<br/>warehouse.workforce.events<br/>ShiftPlanCommitted<br/>(LABOR and committed heads)"| BC
    in3 ==>|"evt - Kafka<br/>warehouse.facility.events<br/>LocationSlotRegistered,<br/>LocationSlotDecommissioned"| BC
    in4 ==>|"evt - Kafka<br/>warehouse.order-management.events<br/>OrderAllocated,<br/>OrderPartiallyAllocated"| BC
    in0 -->|"cmd - REST only (ADR 0023)<br/>Receive workload forecast,<br/>Commit labour plan"| BC
    in0 -.->|"qry - REST only<br/>Get workload forecast,<br/>Get / list labour plans"| BC
    in5 ==>|"evt - Kafka<br/>warehouse.labor-performance.events<br/>LaborStandardDefined,<br/>LaborStandardRevised"| BC
    linkStyle 0 stroke:#1971c2,stroke-width:1.5px
    linkStyle 1 stroke:#2f9e44,stroke-width:1.5px
    linkStyle 2 stroke:#2f9e44,stroke-width:1.5px
    linkStyle 3 stroke:#2f9e44,stroke-width:1.5px
    linkStyle 4 stroke:#e8590c,stroke-width:2.5px
    linkStyle 5 stroke:#e8590c,stroke-width:2.5px
    linkStyle 6 stroke:#e8590c,stroke-width:2.5px
    linkStyle 7 stroke:#1971c2,stroke-width:1.5px
    linkStyle 8 stroke:#2f9e44,stroke-width:1.5px
    linkStyle 9 stroke:#e8590c,stroke-width:2.5px
    class BC bc
```

### Outbound

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 14, "rankSpacing": 40, "padding": 6}}}%%
flowchart LR
    classDef bc fill:#fff3bf,stroke:#e67700,stroke-width:1.5px,color:#000
    classDef card fill:#fff9db,stroke:#f08c00,color:#000,text-align:left
    classDef ctx fill:#e7f5ff,stroke:#1c7ed6,color:#000
    classDef actor fill:#fff4e6,stroke:#e8590c,color:#000
    classDef ext fill:#ffe3e3,stroke:#c92a2a,color:#000
    classDef self fill:#f1f3f5,stroke:#868e96,color:#000
    classDef none fill:#f8f9fa,stroke:#adb5bd,stroke-dasharray:5 5,color:#495057
    BC["<b>warehouse-planning - Core subdomain - WES tier</b>"]:::bc
    subgraph OUT["Outbound - whom it calls or notifies"]
        direction TB
        out0["order-management<br/>(consumer)"]:::ctx
        out1["network-inventory-planning"]:::ctx
        out2["none today"]:::none
        out3["own cmd/planning-projector"]:::self
        out4["operators (dead-letter<br/>triage)"]:::self
        out5["workforce-management<br/>(labour requirement copy)"]:::ctx
    end
    BC ==>|"evt - Kafka<br/>warehouse.warehouse-planning.events<br/>CapacityPlanCreated,<br/>CapacityPlanPublished,<br/>CapacityShortageDetected"| out0
    BC ==>|"evt - Kafka<br/>warehouse.warehouse-planning.events<br/>CapacityPlanPublished"| out1
    BC ==>|"evt - Kafka<br/>warehouse.warehouse-planning.events<br/>BottleneckDetected,<br/>WorkloadForecastReceived,<br/>LabourPlanDriftDetected"| out2
    BC ==>|"evt - Kafka<br/>warehouse.warehouse-planning.analytics<br/>the four plan types (projected),<br/>the three requirement types<br/>(acknowledged)"| out3
    BC ==>|"evt - Kafka workforce,<br/>facility, order-management,<br/>labor-performance .dlq<br/>a message that failed 5 times"| out4
    BC ==>|"evt - Kafka<br/>warehouse.warehouse-planning.events<br/>LabourPlanCommitted"| out5
    linkStyle 0 stroke:#e8590c,stroke-width:2.5px
    linkStyle 1 stroke:#e8590c,stroke-width:2.5px
    linkStyle 2 stroke:#e8590c,stroke-width:2.5px
    linkStyle 3 stroke:#e8590c,stroke-width:2.5px
    linkStyle 4 stroke:#e8590c,stroke-width:2.5px
    linkStyle 5 stroke:#e8590c,stroke-width:2.5px
```

Source: the Inbound Communication and Outbound Communication tables of this
page, which map to `internal/adapters/inbound/{http,kafka,mcp}` and `internal/adapters/outbound/`. The diagram omits assumptions, verification metrics, open
questions and the ubiquitous language (sections below), the relationship
pattern per message (OHS, ACL, Conformist, Customer/Supplier - see the
tables) and anything the tables mark as deprecated or platform-only
(health probes).

## Name

**Warehouse Planning** (`warehouse-planning`, Go module
`github.com/claudioed/warehouse-planning`, GitHub `IQVO/warehouse-planning`).

## Purpose

Answer *can this warehouse process the demand assigned to it, given its
labor, location, equipment, station, conveyor and buffer constraints?* It
holds the usable throughput of each process at each site and window
(`ProcessCapacity`), composes it at read time into a normalized end-to-end
path capacity, compares it with the demand assigned to a window in a
`CapacityPlan`, and announces shortages and bottlenecks as events. Since ADR
0022 and ADR 0023 it also owns the labour **requirement**: a copy of
labor-performance's engineered standards prices the labour each plan step
needs, and the `WorkloadForecast` and the shift `LabourPlan` (moved here from
wes-work-planning) state the heads a path needs per shift, published as
`LabourPlanCommitted` for workforce-management, which owns the supply. It does not
own labor scheduling or supply, the engineered standards, storage slotting,
stock, execution, or path capability and eligibility authoring (ADR 0001,
Consequences; ADR 0023).

## Strategic Classification

| Axis | Verdict | Evidence |
| --- | --- | --- |
| Domain | **Core** | ADR 0001; see the [core domain chart](/docs/ddd/core-domain-chart) |
| Business model | **Risk reduction / engagement creator**: it does not earn revenue itself; it protects promised delivery by detecting a capacity shortage before the window starts | `CapacityShortageDetected` is consumed by `order-management` |
| Evolution | **Custom-built** (recently out of genesis) | Created 2026-10-03, core rules changed by ADRs 0002, 0003 and 0004 |

## Domain Roles

| Role | Applies? | Notes |
| --- | --- | --- |
| Analysis context | **Yes** (primary) | Composes upstream facts into capacity, shortage and bottleneck; never executes work. |
| Specification context | **Yes** | Operators declare process paths, station standards and constraints that the computation uses. |
| Gateway / Open Host Service | **Yes** | REST, MCP and the `warehouse.warehouse-planning.events` Published Language. |
| Execution context | No | It never dispatches, routes or assigns work. |
| Analytics / reporting | **Yes**, inside the context | `cmd/planning-projector` and `cmd/planning-reports` over a separate analytical database (ADR 0005). |

## Inbound Communication

| Collaborator | Message | Type | Channel | Relationship |
| --- | --- | --- | --- | --- |
| `workforce-management` | `ShiftPlanCommitted` (one message per PathPlan line) | Event | Kafka `warehouse.workforce.events`, `com.warehouse.wes.workforce-management.shiftplan.ShiftPlanCommitted` | Upstream OHS + PL; this side is an ACL (`labor_capacity_consumer.go`): a LABOR constraint, and for a line with a `shift_id` the committed heads of the labour plan drift (ADR 0023) |
| `labor-performance` | `LaborStandardDefined`, `LaborStandardRevised` | Event | Kafka `warehouse.labor-performance.events`, `com.warehouse.wes.labor-performance.standard.*` | Upstream OHS + PL; ACL (`labor_standard_consumer.go`, always on, ADR 0022) |
| `facility-layout` | `LocationSlotRegistered` | Event | Kafka `warehouse.facility.events`, `com.warehouse.wms.facility-layout.locationslot.LocationSlotRegistered` | Upstream OHS + PL; ACL (`storage_capacity_consumer.go`) |
| `facility-layout` | `LocationSlotDecommissioned` | Event | Kafka `warehouse.facility.events`, `com.warehouse.wms.facility-layout.locationslot.LocationSlotDecommissioned` | Upstream OHS + PL; ACL |
| `order-management` | `OrderAllocated` | Event | Kafka `warehouse.order-management.events`, `com.warehouse.wes.order-management.order.OrderAllocated` | Upstream OHS + PL; ACL (`order_demand_consumer.go`, always on) |
| `order-management` | `OrderPartiallyAllocated` | Event | Kafka `warehouse.order-management.events`, `com.warehouse.wes.order-management.order.OrderPartiallyAllocated` | Upstream OHS + PL; ACL (always on) |
| Operator / `warehouse-console` remote | Register process capacity constraint | Command | REST `POST /process-capacities`; MCP `register_process_capacity_constraint` | This context is the OHS |
| Operator / remote | Get effective process capacity | Query | REST `GET /process-capacities`; MCP `get_effective_process_capacity` | OHS |
| Operator | Declare a process flow | Command | process-path-management `PUT /process-flows/{flowId}`; consumed here as the `process_flows` copy (ADR 0025; the local `POST /process-paths` route is removed — one release of 410 shipped in v2.0.4) | ACL |
| `process-path-management` | Record process flow | Command (event-fed) | Kafka `ProcessFlowDefined/Revised/Retired` on `warehouse.process-path-management.events` -> the `process_flows` copy, applied only when its `version` is greater (ADR 0025) | ACL |
| `warehouse-console` remote | List process paths | Query | REST `GET /process-paths` (each item `source: flow\|local`) and `GET /process-paths/{id}` | OHS |
| Operator / remote / `warehouse-ops-agent` | Get process path capacity | Query | REST `GET /process-paths/{id}/capacity`; MCP `get_process_path_capacity` | OHS (the agent is a Customer of the MCP tool) |
| Operator / remote | Create capacity plan | Command | REST `POST /capacity-plans`; MCP `create_capacity_plan` | OHS |
| Operator / remote | Publish capacity plan | Command | REST `POST /capacity-plans/{id}/publications`; MCP `publish_capacity_plan` | OHS |
| Operator / remote / `warehouse-ops-agent` | Get capacity plan | Query | REST `GET /capacity-plans/{id}`; MCP `get_capacity_plan` | OHS |
| `warehouse-console` remote | List capacity plans | Query | REST `GET /capacity-plans` | OHS |
| Operator / remote | Compare plan scenarios | Query | REST `GET /capacity-plans/comparisons?ids=` (ADR 0024) | OHS |
| Operator / remote | Declare station standard | Command | REST `PUT /station-standards/{location}/{process_type}`; MCP `declare_station_standard` | OHS |
| Operator / remote / `warehouse-ops-agent` | List station standards | Query | REST `GET /station-standards`; MCP `list_station_standards` | OHS |
| Operator / remote / `warehouse-ops-agent` | Get storage capacity | Query | REST `GET /storage-capacity`; MCP `get_storage_capacity` | OHS |
| Operator / remote | Get expected demand | Query | REST `GET /demand`; MCP `get_expected_demand` | OHS |
| Planner / `e2e-tests` warehouse-day simulation | Receive workload forecast | Command | REST `PUT /workload-forecasts/{site_id}/{path_id}` (no MCP tool, ADR 0023 decision 7) | OHS |
| Planner / simulation | Get workload forecast | Query | REST `GET /workload-forecasts/{site_id}/{path_id}` | OHS |
| Planner / simulation | Commit labour plan | Command | REST `PUT /labour-plans/{site_id}/{shift_id}/{path_id}` | OHS |
| Planner / simulation | Get / list labour plans | Query | REST `GET /labour-plans/{site_id}/{shift_id}/{path_id}`, `GET /labour-plans?site_id=&shift_id=` | OHS |
| Analyst / dashboard | Bottleneck frequency, shortage trend, plan throughput, freshness | Query | REST `GET /reports/bottleneck-frequency`, `/reports/shortage-trend`, `/reports/plan-throughput`, `/reports/freshness` on `cmd/planning-reports` | OHS (read-only) |

No REST or MCP endpoint is authenticated (fleet-wide revert of 2026-09-11).

## Outbound Communication

The context makes **no** synchronous call to any sibling (ADR 0001). Everything
outbound leaves through the transactional outbox and the relay in `cmd/api`.

| Collaborator | Message | Type | Channel | Relationship |
| --- | --- | --- | --- | --- |
| `order-management` | `CapacityPlanCreated` | Event | Kafka `warehouse.warehouse-planning.events`, `com.warehouse.wes.warehouse-planning.capacityplan.CapacityPlanCreated` | This context upstream, OHS + PL; `order-management` downstream with an ACL (its `planned_capacity_consumer.go`, opt-in) |
| `order-management`, `network-inventory-planning` (its `published_capacity_plan` read model) | `CapacityPlanPublished` | Event | same topic, `com.warehouse.wes.warehouse-planning.capacityplan.CapacityPlanPublished` | OHS + PL |
| `order-management` | `CapacityShortageDetected` | Event | same topic, `com.warehouse.wes.warehouse-planning.capacityplan.CapacityShortageDetected` | OHS + PL |
| none today (`order-management` ignores it) | `BottleneckDetected` | Event | same topic, `com.warehouse.wes.warehouse-planning.capacityplan.BottleneckDetected` | OHS + PL |
| `workforce-management` (its `labour_requirements` copy, ADR 0043) | `LabourPlanCommitted` | Event | same topic, `com.warehouse.wes.warehouse-planning.labourplan.LabourPlanCommitted` | OHS + PL; workforce-management downstream with an ACL |
| none today | `WorkloadForecastReceived` | Event | same topic, `com.warehouse.wes.warehouse-planning.workloadforecast.WorkloadForecastReceived` | OHS + PL |
| none today (surfaced to planners) | `LabourPlanDriftDetected` | Event | same topic, `com.warehouse.wes.warehouse-planning.labourplan.LabourPlanDriftDetected` | OHS + PL |
| own `cmd/planning-projector` | the four plan types (projected) and the three requirement types (acknowledged, not projected) | Event | Kafka `warehouse.warehouse-planning.analytics` (dataschema `...:analytics:<EventName>:v1`) | Internal to this context (ADR 0005) |
| operators (dead-letter triage) | a message that failed 5 times | Event (copy) | Kafka `warehouse.workforce.events.dlq`, `warehouse.facility.events.dlq`, `warehouse.order-management.events.dlq`, `warehouse.labor-performance.events.dlq`, `warehouse.warehouse-planning.analytics.dlq` | Internal operational channel |

## Ubiquitous Language

Full glossary with code identifiers: [Ubiquitous language](/docs/ddd/ubiquitous-language).
Top terms: **ProcessCapacity**, **CapacityConstraint**, **CapacityRate**,
**CapacityWindow** (and *covers*), **WorkloadProfile**, **ProcessPath**,
**ProcessPathCapacity**, **StationStandard**, **Station count**, **Site /
location**, **CapacityPlan**, **Shortage**, **Bottleneck**, **Expected
demand**, **DemandSource**, and on the requirement side **Labour standard**,
**Labour requirement**, **Workload forecast**, **Labour plan**, **Planned
heads**, **Heads source**, **Committed heads**, **Labour plan drift**.

## Business Decisions

1. A capacity number always carries a window, and a registered window applies
   to a planning window only when it **covers** it; per constraint type the
   newest window start wins (ADR 0003).
2. Station capacity is `count x StationStandard`, composed at read time and
   never stored; stations without a standard give a warning, never an invented
   throughput (ADR 0002).
3. Every candidate rate is normalized to ORDER per hour through the
   `WorkloadProfile` before it is compared; `LINE` cannot be normalized and is
   rejected (`ErrUnsupportedNormalizationUnit`).
4. A `ProcessCapacity` holds one native unit (`ErrUnitMismatch`).
5. `shortage = max(0, demand - capacity over window)`; demand equal to capacity
   is not a shortage, and the plan keeps the requested window.
6. A plan is published at most once (`ErrAlreadyPublished`, `409`); shortage and
   bottleneck events are raised only at publish and only when `shortage > 0`. Publishing
   supersedes the plan published before it for the same site, location, path and window
   (`SUPERSEDED`, terminal, `CapacityPlanSuperseded`, ADR 0024); a superseded plan cannot be
   published again (`ErrSuperseded`, `409 capacity-plan-superseded`).
7. An omitted `assigned_demand` defaults to the expected orders; zero orders is
   *no data* and rejects the plan (`ErrMissingAssignedDemand`), never a
   zero-demand plan (ADR 0004).
8. No live cross-context lookup, ever; stock from `inventory-storage` is never
   read (ADR 0001).
9. A step's labour requirement is `tasks x standard seconds`, from the
   labor-performance copy resolved at the window start; no standard or no task
   factor is *unknown*, never a guessed number (ADR 0022).
10. `planned_heads <= installed_stations`; omitted heads are
    `ceil(forecast units due in the shift / (rate x hours))`, and zero forecast
    buckets in the shift is *no data* (`422 missing-planned-heads`), never zero
    heads (ADR 0023).
11. A `PUT` that changes nothing raises nothing; the labour plan drift is
    raised only when non-zero and new, and never corrects the plan or the
    commitment (ADR 0023 decision 3).

## Assumptions

- The labor window is `[event time, event time + planned_hours)`: no upstream
  field carries a shift start (ADR 0001 Addendum).
- `planned_rate` is in units per hour (`laborRateUnit = UnitUnit`), a
  documented default.
- Site = building id = the first dash-separated segment of a facility zone id.
- An order is attributed to the site its event names (`site_id`,
  order-management ADR 0050), or to the fallback site `DEMAND_SITE_ID` when it
  names none (ADR 0021). A task completion is attributed the same way: its event's optional `site_id`, else the fallback (ADR 0028).
- The WorkloadProfile factors are supplied on each request (no persistence).
- The labour plan drift matches site and shift exactly as sent on both sides
  (the path code is canonical, trimmed and upper case), and relies on the per-key order of workforce-management's topic (no
  stale-event guard on the event time).

## Verification Metrics

- Golden exact-JSON tests per published type on both topics
  (`encoder_test.go`, `analytics_encoder_test.go`).
- `make mutation-fast` (gremlins) is blocking in CI on `processcapacity`,
  `capacityplan` and `processpath`; coverage gate 90% on domain + application.
- Outbox atomicity and redelivery proven with testcontainers Postgres and
  Kafka (`capacity_plan_outbox_integration_test.go`,
  `relay_integration_test.go`, `atomic_consumers_integration_test.go`).
- Business: the Tier-2 counter `warehouse_planning.capacity_plans.created`
  with an outcome attribute (ADR 0011); the `GET /reports/freshness` lag of the
  analytical projection.

## Open Questions

- When will `workforce-management` publish a real shift start and an explicit
  unit for `planned_rate`?
- Should the `WorkloadProfile` be persisted per warehouse instead of travelling
  on every request?
- How should demand be attributed to sites once order-management events carry
  a fulfillment site, and should cancellations be netted?
- Observed-capacity feedback from `fulfillment-execution` / `wes-work-planning`
  and demand from `network-fulfillment` are anticipated by ADR 0001 but have no
  code yet.
