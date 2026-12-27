---
description: "ADR 0028: observed-capacity task completions are attributed to the optional site_id of fulfillment-execution's TaskCompleted (its ADR 0070), with DEMAND_SITE_ID as the fallback; supersedes ADR 0017 decision 3 for completions."
---

# ADR 0028: Task completions are attributed to the event's own site

## Status

Accepted (2026-12-13). Supersedes [ADR 0017](./0017-inbound-labour-demand-and-observed-capacity-feedback.md)
decision 3 (site attribution) for task completions, and the line of
[ADR 0021](./0021-order-demand-and-labour-read-the-events-own-site.md) decision 4
that makes `DEMAND_SITE_ID` "the only attribution for task completions". It
changes nothing else in either ADR. Additive: no topic, no CloudEvents type,
no extension attribute, no migration, no environment variable and no consumer
group changes; `DEMAND_SITE_ID` stays required (ADR 0021 decision 4).

## Context

ADR 0017 (Part B) built the observed-capacity read model from
fulfillment-execution's `TaskCompleted`. That event carried no site, so
decision 3 attributed every completion to the ONE configured site
`DEMAND_SITE_ID`, stored as `observed_capacity.location` (migration `0010`).
ADR 0021 closed the same hot spot for orders (order-management's optional
`site_id`, its ADR 0050) and left it open for completions.

fulfillment-execution now publishes the optional `data.site_id` on
`TaskCompleted` (its ADR 0070, merged; additive on the v1 payload, the
`dataschema` stays `urn:warehouse:fulfillment-execution:events:TaskCompleted:v1`).
It is the site the task's work was done at, matches `^[A-Z0-9]+$`, and is
omitted (never an empty string) when the task knows no site. With a second site
in the fleet, attributing every completion to `DEMAND_SITE_ID` credits the
floor work of one site to another and `GET /capacity-plans/{id}/variance`
compares a plan against the wrong site's throughput.

The pinned copy of the producer's contract
(`internal/adapters/inbound/kafka/testdata/fulfillment-execution.asyncapi.yaml`)
was refreshed from fulfillment-execution's `origin/develop`; its `TaskCompleted`
examples now carry `site_id`. It was refreshed again from the same develop after the producer added the
`warehouse.facility.events` channel it consumes from facility-layout; this service does not read that channel and
does not consume anything new from the file: `TaskCompleted` stays the only type acted on. It was refreshed a third time after the producer added
`TaskLeaseReleased` to `warehouse.fulfillment.events` (published only with `EQUIPMENT_REQUIREMENTS=on`): a leased
task went back to the pool, a fact that is not a completion, so it is deliberately ignored (named in the contract
test, its example runs through the real handler and is skipped without error). `TaskCompleted` is unchanged.

Alternatives rejected: a per-site consumer group or topic filter (a new
variable and a consumer per site for nothing the payload does not already
say); deriving a site from a task id, work unit id or bin prefix (the producer
says never to); dropping `DEMAND_SITE_ID` (events published before the field,
and tasks that know no site, would be lost or dead-lettered).

## Decision

1. **The event's own site wins.** `ObservedCapacityConsumer` reads the optional
   `data.site_id`. When it is non-empty after `strings.TrimSpace`, the
   completion's `location` is that value. This is the rule
   `OrderDemandConsumer.siteOf` applies to orders (ADR 0021 decision 1).
2. **`DEMAND_SITE_ID` is the fallback.** When `site_id` is absent, `null`,
   empty or only whitespace, the completion is attributed to the configured
   site exactly as before. `DEMAND_SITE_ID` stays REQUIRED, so an unsited task
   is never dropped and never dead-lettered for lacking a site. Its meaning in
   the configuration docs is "the fallback site" for orders and for task
   completions.
3. **Nothing else moves.** The identity of a bucket stays `(location,
   process_type, bucket_start)` (migration `0010`); `process_type` is still the
   upper-cased `task_type`. Idempotency is unchanged: the claim is the CloudEvents
   `id` in `processed_events` and the additive bucket write commits with it in
   one unit of work, so a replayed event counts once whatever its site. No
   migration, no new env var, consumer group or event type.
4. **The read side is unchanged.** `GetCapacityPlanVariance` still reads
   `Throughput(plan.Location(), STEP, window)`. A plan therefore sees a
   completion only when its `location` EQUALS the completion's site code (or,
   for an unsited completion, the fallback site). A plan whose `location` is a
   building or other code that is not the site code keeps reading no data for
   sited completions; this is the existing rule that `location` is the site
   code (ADR 0021), now true for completions as well.

## Consequences

- Completions of two sites no longer mix: each plan's variance counts its own
  site's floor work. The hot spot "task completions carry no site" is closed
  for completions that carry one.
- **No backfill.** Rows written before this change stay under the fallback
  site they were stored under. They are re-attributed only by replaying the
  topic into an empty read model (the mechanism ADR 0004 section 4 and ADR
  0021 decision 5 describe for a changed `DEMAND_SITE_ID`); a replay under a
  new consumer group alone would add every completion a second time, because
  the old buckets and claims remain. This ADR does not ask for a replay.
  During the transition a site's history may sit partly under the fallback and
  partly under its own code.
- A deployment whose plans are located at `DEMAND_SITE_ID` while the producer
  now sites tasks at another code will see those plans' observed side go to
  `has_data: false` for new completions. That is correct attribution, and the
  remedy is the plan's `location`, not a configuration flag.
- An unsited task (older producer, or a task that knows no site) is still
  counted, under `DEMAND_SITE_ID`.
- The consumer contract test asserts each pinned golden `TaskCompleted` lands
  at its own `site_id`, or at the configured site when it carries none.

## Explicit non-goals

- No change to ADR 0017 Part A, decisions 2, 4, 6 and 7, or to any other part of
  Part B (the unit is a task, not an order; the comparison is advisory).
- No site validation beyond trimming: the producer constrains the pattern.
- No change to the `observed_capacity` schema, the REST or MCP surface or the
  outbox.
