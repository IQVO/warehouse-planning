---
id: observability
title: Observability
sidebar_label: Observability
---

# Observability

Telemetry is pushed, not scraped. **No binary serves a `/metrics`
endpoint.** All five binaries call `telemetry.Setup`
(`internal/adapters/outbound/telemetry/telemetry.go`,
[ADR 0011](/docs/adr/0011-standard-metrics-adoption),
[ADR 0030](/docs/adr/0030-fleet-observability-standard-v2)). Setup installs a
TracerProvider and a MeterProvider, both exporting over OTLP/gRPC without TLS
to `OTEL_EXPORTER_OTLP_ENDPOINT` (default `localhost:4317`). Metrics are pushed
every 30 s. The exporter connects lazily, so a missing Collector drops
telemetry and never blocks boot.

The global propagator is W3C `traceparent` plus baggage, so an incoming
request's trace context continues into the server span.

## Resource attributes

| Attribute | Value |
| --- | --- |
| `service.name` | `warehouse-planning` (`cmd/api`), `warehouse-planning-mcp` (`cmd/mcp`), `warehouse-planning-projector` (`cmd/planning-projector`), `warehouse-planning-reports` (`cmd/planning-reports`), `warehouse-planning-a2a` (`cmd/a2a`); `OTEL_SERVICE_NAME` overrides each (chart `otel.serviceName` plus the suffix) |
| `service.version` | `SERVICE_VERSION`, default `dev` |
| `deployment.environment.name` | `ENVIRONMENT`, default `local` |
| SDK defaults | `telemetry.sdk.*` from `resource.Default()` |

The chart renders `OTEL_EXPORTER_OTLP_ENDPOINT` (`otel.endpoint`, default
`otel-collector.observability.svc.cluster.local:4317`, while `otel.enabled`),
`SERVICE_VERSION` (`image.tag`) and `ENVIRONMENT` (`environment`, default
`local`) on the `api`, `mcp`, projector and reports Deployments
([ADR 0015](/docs/adr/0015-projector-telemetry-and-chart-otel-env)), the same
values as the sibling charts. `warehouse-infra` sets none of them for this
service, so in the k3s cluster every pod exports to the in-cluster Collector
with the image tag as `service.version`.

## Metric instruments

| Instrument | Type | Unit | Attributes | Emitted by | Source |
| --- | --- | --- | --- | --- | --- |
| `warehouse_planning.capacity_plans.created` | Int64 counter | `{plan}` | `outcome` = `created` or `rejected` | every `CreateCapacityPlan` attempt, through REST (`cmd/api`) or MCP (`cmd/mcp`). Every error counts as `rejected`: validation failures, a missing path, missing capacity, missing demand, and infrastructure failures as well. | `internal/adapters/outbound/telemetry/metrics.go`, recorded in `internal/application/usecases/create_capacity_plan.go` |
| `http.server.request.duration` | Float64 histogram | `s` | `http.method`, `http.scheme`, `http.route` (chi route pattern). **No status-code attribute** in otelchi v0.12.3. The `service.name` is set as an instrumentation-scope attribute. | every request on the `api`, `mcp`, `a2a` and reports routers; `http.server.active_requests` alongside | `internal/adapters/httpobs` |
| `go.memory.used`, `go.memory.limit`, `go.memory.allocated`, `go.memory.allocations`, `go.memory.gc.goal`, `go.goroutine.count`, `go.processor.limit`, `go.config.gogc` | runtime gauges and counters | per OTel Go semconv | as defined by `go.opentelemetry.io/contrib/instrumentation/runtime` v0.71.0 | `cmd/api`, `cmd/mcp`, `cmd/planning-projector`, `cmd/planning-reports` | `runtime.Start` in `telemetry.go` |

The histogram's bucket boundaries are 0.005, 0.01, 0.025, 0.05, 0.075, 0.1,
0.25, 0.5, 0.75, 1, 2.5, 5, 7.5 and 10 s. In Prometheus, after the Collector's
translation, the instruments appear as
`warehouse_planning_capacity_plans_created_total`,
`http_server_request_duration_seconds_*`, `go_goroutine_count` and
`go_memory_used_bytes`.

There are **no** metrics for Kafka consumption, consumer lag, dead-lettering,
outbox backlog or relay failures (Postgres has `pgxpool.*`). Watch those through traces, logs, the
database and the broker (see [Suggested alerts](#suggested-alerts)).

## Traces

- **Server spans**: one per request on the REST, reports, MCP and A2A routers (`httpobs.UseObservability`), named by the chi route pattern. `/healthz` and `/readyz` are excluded from spans, metrics and request logs.
- **Kafka**: `kafka.produce <topic>` per relayed or dead-lettered message and `kafka.consume <topic>` per consumed message. The W3C context is stored in the outbox row ([ADR 0014](/docs/adr/0014-trace-context-crosses-the-outbox)) and travels in the message headers.
- **Postgres**: statement spans under the current span (no bound values; error messages replaced, SQLSTATE kept) and `pgxpool.*` statistics.
- **MCP and A2A**: `mcp.tool <name>` and `a2a.skill <id>` spans; unregistered names read `unknown`.

## Logs

Every binary writes JSON lines to stdout through `log/slog`
(`slog.NewJSONHandler` wrapped in `telemetry.WithTraceContext`). The level comes from `LOG_LEVEL`. Each line has
`time`, `level` and `msg`; a line written under a span also has `trace_id` and
`span_id`. Each HTTP request logs `http request` with the route pattern. The common structured keys are:

| Key | Appears on |
| --- | --- |
| `error` | every failure line |
| `topic`, `group_id`, `brokers` | consumer and relay start lines (`consumer running` (with `consumer` = `labor-capacity`, `storage-capacity`, `order-demand`, `inbound-demand` or `observed-capacity`), `analytics consumer running`, `outbox relay running`) |
| `partition`, `offset`, `attempt`, `max_attempts`, `retry_in` | `... handling failed; retrying the same message` and `... offset commit failed; retrying the same message` |
| `attempts` | `... handling failed after the maximum attempts; dead-lettering the message` |
| `dlq_topic` | `analytics: dead-lettering a message that can never be projected` |
| `suppressed_since_last_warning` | `analytics: skipping message that is not a CloudEvents 1.0 event ...` (at most one line a minute) |
| `publisher`, `interval`, `max_attempts` | `outbox relay running` |
| `outbox_id`, `topic`, `event_type`, `key`, `attempts`, `max_attempts`, `error` | ERROR `outbox relay: row reached the attempt cap and is excluded from future claims; ...`, logged once for the failure that reaches `OUTBOX_MAX_ATTEMPTS` ([ADR 0013](/docs/adr/0013-outbox-relay-attempt-cap)) |
| `service_name`, `service_version`, `environment`, `otlp_endpoint` | `telemetry configured` (`cmd/planning-projector`) |
| `dependency`, `error` | WARN `readiness: dependency is not ready` (`postgres`, `kafka`, `analytics-postgres`) |
| `op`, `attempt`, `in`, `err` | `retrying` and `succeeded after retry` from the boot retry (migrations, first ping) |
| `migrations_path` | `postgres adapters configured` |
| `site_id` | `order demand consumer running` |
| `drain_delay` | `shutdown: readiness flipped to not-ready; waiting for traffic to drain` |
| `consumer`, `worker` | `consumer stopped`, `worker did not stop before the shutdown drain deadline` |

## Dashboards

`warehouse-infra` provisions one Grafana dashboard for this context:
`terraform/dashboards/contexts/warehouse-planning.json` (uid
`warehouse-warehouse-planning`). It has these rows:

- **API Gateway (Kong)**: request rate by status code, 5xx ratio, and p95 request latency compared with upstream latency, from `kong_*` metrics on the `httproute.warehouse-systems.warehouse-planning.*` services.
- **Service HTTP RED**: request rate by `service_name` and `http_route`, a 5xx panel, and p95 duration by `service_name`, from `http_server_request_duration_seconds_*` with `service_name=~"warehouse-planning.*"`.
- **Business metrics**: `warehouse_planning_capacity_plans_created_total` by `outcome`.
- **Go runtime**: `go_goroutine_count` and `go_memory_used_bytes`.
- **Logs (Loki)**: the live stream for `app="warehouse-planning"` with the Istio containers excluded, volume by level, and ERROR or WARN only.

Two caveats, all visible in code:

- The service 5xx panel filters on `http_response_status_code` or `http_status_code`. The histogram has neither attribute (see above), so that panel stays empty. Use the Kong 5xx panel instead.
- The projector serves no HTTP route, so it never appears on the HTTP panels; it does appear on the Go runtime panels as `warehouse-planning-projector` since ADR 0015.

## Suggested alerts

These are built only from signals that exist today:

| Alert | Signal | Why |
| --- | --- | --- |
| Outbox backlog | `SELECT count(*), min(created_at) FROM outbox_events WHERE published_at IS NULL` rising, or `max(attempts)` growing with a `last_error` | The relay is failing (broker down) and order-management is not seeing plans. |
| Outbox rows excluded by the attempt cap | `SELECT count(*) FROM outbox_events WHERE published_at IS NULL AND attempts >= 20` (the `OUTBOX_MAX_ATTEMPTS` value) above 0, or the Loki ERROR line `row reached the attempt cap` | A poison row (or a long broker outage) was excluded; it is never retried until an operator re-arms it ([Runbook](/docs/operations/runbook#outbox-relay)). |
| DLQ growth | the end offsets of `warehouse.workforce.events.dlq`, `warehouse.facility.events.dlq`, `warehouse.order-management.events.dlq`, `warehouse.dock-scheduling.events.dlq`, `warehouse.fulfillment.events.dlq` and `warehouse.warehouse-planning.analytics.dlq` increasing | A message was given up on and nothing re-drives it. |
| Consumer lag | `kafka-consumer-groups.sh --describe` for the seven groups (the six consumers of `cmd/api` and the projector) | A wedged partition: the analytics consumer retries transient errors forever. |
| Analytics freshness | `GET /reports/freshness` `lag_seconds` above a threshold | The projector is stuck or down (it has no metrics of its own). |
| Plan rejections | `rate(warehouse_planning_capacity_plans_created_total{outcome="rejected"}[15m])` as a share of all attempts | Callers send plans the invariants refuse, or capacity data or demand is missing. |
| Latency | p95 of `http_server_request_duration_seconds` by `service_name` | REST, MCP or reports slow-down. |
| Restarts and ERROR logs | pod restarts, plus the Loki `level="ERROR"` rate | Boot-retry exhaustion, or a consumer that stopped. |
