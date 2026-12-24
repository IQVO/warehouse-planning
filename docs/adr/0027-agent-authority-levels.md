# 0027. Agent authority levels on every MCP tool and A2A skill (AS-1)

- Date: 2026-12-06
- Status: Accepted
- Deciders: owner (Agentic Standard v2, AS-1; AI product remediation plan D12), warehouse-planning adoption

## Context

The fleet Agentic Standard v2 (warehouse-docs `docs/architecture/agentic-standard.md`
and `agentic-coordination.md`) requires every agent-facing operation to
declare an **authority level** so a delegating agent, a host and a reviewer can
tell at discovery time what a call is allowed to do:

- **L1** reads facts and changes nothing;
- **L2** returns a recommendation or proposal and changes nothing (read-only,
  raises no event);
- **L3** changes state (the caller is accountable; it may raise events);
- **L4** is an autonomous write with no human gate.

The fleet capability graph (warehouse-docs
`docs/architecture/agent-capability-graph.json`) listed this context's two A2A
skills (`path_capacity`, `evaluate_capacity_plan`, [ADR 0018](0018-a2a-inbound-adapter.md))
as `unclassified`, and none of the thirteen MCP tools ([ADR 0008](0008-mcp-server-adoption.md))
carried a level either, so the catalogue could not classify them.

## Decision

1. **MCP.** Every tool registered by `internal/adapters/inbound/mcp` declares
   exactly one level in its `tools/list` `_meta` under the key
   `com.warehouse/authority` (`authority.go`: `authorityMetaKey`,
   `authorityL1`, `authorityL3`, `authorityMeta(level)`). The tools registered
   only when their use case is wired (the ADR 0017 trio) carry it too. The
   registry golden `internal/adapters/inbound/mcp/testdata/tool_registry.golden.json`
   pins the `_meta` of every tool.
2. **A2A.** Every skill on the Agent Card carries exactly one tag
   `authority:L<n>`, next to its existing `read` / `write` tag.
3. **Levels.** Decided per handler, not per name:

   | Surface | Operation | Level | Why |
   | --- | --- | --- | --- |
   | MCP | `get_effective_process_capacity` | L1 | reads the registered constraints of one key |
   | MCP | `get_process_path_capacity` | L1 | composes stored registrations and station tallies into a rate; persists nothing and recommends nothing |
   | MCP | `get_capacity_plan` | L1 | reads one stored plan |
   | MCP | `list_station_standards` | L1 | reads declared standards |
   | MCP | `get_storage_capacity` | L1 | reads the facility-layout read model |
   | MCP | `get_expected_demand` | L1 | reads the order demand read model |
   | MCP | `get_inbound_demand` | L1 | reads the dock-appointment read model |
   | MCP | `get_capacity_plan_variance` | L1 | compares a stored plan with observed throughput; "advisory" but a measured fact, never a proposal, and it changes nothing |
   | MCP | `register_process_capacity_constraint` | L3 | writes a constraint to the ProcessCapacity store |
   | MCP | `create_capacity_plan` | L3 | stores a DRAFT plan and queues `CapacityPlanCreated` in the outbox; each call creates a plan |
   | MCP | `publish_capacity_plan` | L3 | publishes (irreversible), supersedes the earlier published plan and queues its events |
   | MCP | `declare_station_standard` | L3 | upserts a StationStandard |
   | MCP | `declare_inbound_labour_standard` | L3 | upserts an inbound LabourStandard |
   | A2A | `path_capacity` | L1 | the same composed read as `get_process_path_capacity` |
   | A2A | `evaluate_capacity_plan` | L3 | despite the name it is not a what-if: it runs `CreateCapacityPlan`, stores a DRAFT plan and queues its outbox events (ADR 0018) |

   **No operation is L2.** Nothing here returns a recommendation without
   writing: the one "evaluation" (`evaluate_capacity_plan` / `create_capacity_plan`)
   persists its result, so it is L3; the reads return facts. **No operation is
   L4**, and no ADR grants it here. Only the two levels in use are declared as
   constants. No surface is widened or narrowed: every write reachable before
   this ADR stays reachable, now declared L3.
4. **ReadOnlyHint.** Every L1 tool already declared `readOnlyHint: true` and
   every L3 tool `readOnlyHint: false` with `destructiveHint: true`; no hint
   changed.
5. **Sensors.** `TestEveryAgentToolDeclaresAuthority` exists in both adapters:
   the MCP half lists every tool over the real in-memory session and fails on a
   missing or unknown level, a `readOnlyHint: false` tool that is not L3, a
   read-only tool that is not L1/L2, or a level differing from the table above;
   the A2A half checks every Agent Card skill (a `write` skill must be L3, any
   other L1 or L2). Each has a self-test proving it can fail.

## Consequences

- The capability graph classifies all fifteen operations of this context.
- The level is a declaration, not access control: both surfaces stay
  unauthenticated behind the in-cluster boundary (fleet-wide revert
  2026-09-11, ADR 0008, ADR 0018).
- A new tool or skill fails the build until it declares a level and the table
  in the fitness test (and this ADR, by a new ADR) says which.
- A future read-only what-if (e.g. a plan evaluation that persists nothing) is
  the first candidate for L2; it needs its own ADR row.
