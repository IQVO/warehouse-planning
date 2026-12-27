Feature: In-shift projection per process path (docs/adr/0031)
  Will each path finish before its cutoffs with the heads now working? It
  alerts and moves nobody.

  Background:
    Given the shift projection is on at "2026-12-26T12:00:00Z"

  Scenario: Cutoffs are cumulative
    # 40 units done by 2 heads in 30 minutes: 40 per head per hour.
    Given path "pick" had 2 working heads for the last 30 minutes
    And path "pick" completed 40 units and has open:
      | cutoff               | units |
      | 2026-12-26T13:10:00Z | 81    |
      | 2026-12-26T13:40:00Z | 40    |
    When the projection pass runs
    Then path "PICK" is "AT_RISK" needing 3 heads
    And the projection events are CutoffAtRisk, CutoffAtRisk, PathProjectionUpdated

  Scenario: No heads with backlog is at risk
    Given path "pick" had 2 working heads for the last 30 minutes
    And path "pick" now has 0 working heads
    And path "pick" completed 40 units and has open:
      | cutoff               | units |
      | 2026-12-26T16:00:00Z | 5     |
    When the projection pass runs
    Then path "PICK" is "AT_RISK" needing 1 heads

  Scenario: Without a rate the path is unknown and nothing is raised
    Given path "pick" had 2 working heads for the last 30 minutes
    And path "pick" completed 3 units and has open:
      | cutoff               | units |
      | 2026-12-26T12:20:00Z | 500   |
    When the projection pass runs
    Then path "PICK" is "UNKNOWN"
    And the projection events are PathProjectionUpdated

  Scenario: Stale input raises nothing
    Given path "pick" had 2 working heads for the last 30 minutes
    And path "pick" completed 40 units and has open:
      | cutoff               | units |
      | 2026-12-26T12:20:00Z | 500   |
    And 10 minutes pass with no new snapshot
    When the projection pass runs
    Then path "PICK" is "STALE"
    And the projection events are PathProjectionUpdated

  Scenario: An alert clears only after two passes with margin
    Given path "pick" had 2 working heads for the last 30 minutes
    And path "pick" completed 40 units and has open:
      | cutoff               | units |
      | 2026-12-26T13:30:00Z | 120   |
    And the projection pass runs
    When 1 minutes pass and path "pick" has 20 units open for "2026-12-26T13:30:00Z"
    And the projection pass runs
    Then path "PICK" is "AT_RISK"
    When 1 minutes pass and path "pick" has 20 units open for "2026-12-26T13:30:00Z"
    And the projection pass runs
    Then path "PICK" is "OK"
    And the last projection events are CutoffRiskCleared, PathProjectionUpdated

  Scenario: With the projection off the read is empty and nothing is published
    Given path "pick" had 2 working heads for the last 30 minutes
    When I read the shift projection of "SIM1"
    Then the response status is 200
    And the shift projection lists no paths
    And no projection event is published
