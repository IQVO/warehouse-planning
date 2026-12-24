# Mutation testing

> Tool: gremlins v0.6.0, settings in `.gremlins.yaml` (workers 1, timeout coefficient 30, efficacy and
> mutant-coverage thresholds 99, plain numbers). Run: `make mutation-fast` (alias `make mutation`), the same target
> the blocking `mutation-fast` CI job runs on every PR; `make mutation-full` / the scheduled `mutation` job mutate
> `./internal/domain` as a whole.

## What runs on every PR

`MUTATION_FAST_PKGS` in the Makefile is the single list: the CI job calls `make mutation-fast`, which runs one
`gremlins unleash <pkg>` per package and fails on the first package below a threshold. It holds every class-A
aggregate (see PBT.md "Model-based coverage"), every other domain package with logic, and the analytics report:

`capacityplan`, `processcapacity`, `labourplan`, `workloadforecast` (class A), `processpath`, `processflow`,
`demand`, `inbound`, `laborstandard`, `scheduledshift`, `observed` (classes B/C) and `internal/analytics/report`.

Not mutated: `internal/domain/idempotency` and `internal/domain/pagecursor` (class E: plain structs, no statement
for gremlins to mutate).

Before wave 2 the CI loop listed eight packages and the Makefile nine (CI lacked `processflow`); `inbound` and
`observed` were in neither. Both lists are now the one Makefile variable.

## Measurement per package

Local gremlins v0.6.0, `go clean -testcache` first, one `gremlins unleash <pkg>` per package. "Before" is
origin/develop at f1d4e49 (an rsync copy, same config); "after" is this branch with the wave-2 tests.

| Package | Class | Before (killed / lived / not covered) | After | Efficacy / mutant coverage (after) |
|---|---|---|---|---|
| `internal/domain/capacityplan` | A | 64 / 0 / 0 | 64 / 0 / 0 | 100% / 100% |
| `internal/domain/processcapacity` | A | 40 / 0 / 0 | 40 / 0 / 0 | 100% / 100% |
| `internal/domain/labourplan` | A | 63 / 0 / 0 | 71 / 0 / 0 | 100% / 100% (the scheduled shift's window arithmetic and source rules; gremlins output of the scheduled-shift change) |
| `internal/domain/workloadforecast` | A | 21 / 0 / 0 | 21 / 0 / 0 | 100% / 100% |
| `internal/domain/processpath` | B | 1 / 0 / 0 | 1 / 0 / 0 | 100% / 100% |
| `internal/domain/processflow` | C | 10 / 0 / 0 | 10 / 0 / 0 | 100% / 100% |
| `internal/domain/demand` | C | 13 / 0 / 0 | 13 / 0 / 0 | 100% / 100% |
| `internal/domain/inbound` | C | 45 / 0 / 0 | 45 / 0 / 0 | 100% / 100% (new to the PR set) |
| `internal/domain/laborstandard` | B | 22 / 0 / 0 | 22 / 0 / 0 | 100% / 100% |
| `internal/domain/scheduledshift` | B | n/a (new package) | 8 / 0 / 0 | 100% / 100% (ADR 0029; gremlins v0.6.0, in `MUTATION_FAST_PKGS`) |
| `internal/domain/observed` | B | 29 / 0 / 0 | 29 / 0 / 0 | 100% / 100% (new to the PR set) |
| `internal/analytics/report` | B | 28 / 0 / 0 | 28 / 0 / 0 | 100% / 100% |

Every package already killed every mutant gremlins generates, so the score did not move; the new model and
property tests were checked instead with 19 hand mutations gremlins cannot generate (dropped payload fields,
removed identity checks, shared slices, a skipped supersede step; PBT.md "Model-based coverage"), all killed.
The whole loop takes about 5 minutes locally; the CI job's timeout is 30 minutes.

## Equivalent mutants

None. No package is left out of the PR loop for want of an honest score.
