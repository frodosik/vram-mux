## Purpose

Eviction quality is measurable: every deleted file reports why it went, what role it played,
how many unique tokens were lost, and the score that chose it, in Prometheus and in the log.

## ADDED Requirements

### Requirement: Eviction event contract
The store SHALL report every eviction through one event carrying `Reason`, `Kind`, `Bytes`,
`MarginalTokens`, `TotalTokens`, and `Namespace`. Score-selected evictions report the role
(`root`, `last_key`, `prefix_alias`) and the `ΔT` lost; non-score evictions (age, fingerprint,
superseded, duplicate, unreadable, truncated, stale temporary) report zero/unknown `Kind` and
`MarginalTokens` without panicking, and the caller receives the event for all of them.

#### Scenario: Score eviction event
- **WHEN** a size eviction drops a `prefix_alias` with `ΔT` 4,096
- **THEN** the event reports `reason=size`, `kind=prefix_alias`, `marginal_tokens=4096`, the
  file's bytes, its total token count, and its namespace

#### Scenario: Non-score eviction event
- **WHEN** a fingerprint change deletes files of a namespace
- **THEN** each eviction event reports `reason=fingerprint` with `kind` and `marginal_tokens`
  at zero/unknown, and the store does not panic on an entry with an empty chain

### Requirement: Marginal-token metric
The proxy SHALL export a Prometheus counter `vram_mux_evicted_marginal_tokens_total{reason,kind}`
that increments by the unique tokens lost per eviction. The existing counters
`vram_mux_evictions_total{reason}` and `vram_mux_evicted_bytes_total{reason}` SHALL keep their
names, labels, and semantics unchanged.

#### Scenario: Metric increments
- **WHEN** the store evicts a `prefix_alias` losing 4,096 marginal tokens under the size cap
- **THEN** `vram_mux_evicted_marginal_tokens_total{reason="size",kind="prefix_alias"}`
  increases by 4096, and the `size` series of the two existing counters increase by 1 file and
  its bytes

#### Scenario: Label cardinality bounded
- **WHEN** evictions run for every reason and role over a long uptime
- **THEN** the label values stay within the fixed reason set (`age`, `size`, `disk`,
  `fingerprint`, `superseded`, `duplicate`, `unreadable`, `truncated`, `adopt`, `changed`,
  `not_indexed`, `stale_temporary`) and role set (`root`, `last_key`, `prefix_alias`, `none`).
  Restore failures reach the store through `Forget` as `unreadable`/`truncated`; the cache's
  `restore_failed` ticket action is not a store eviction reason and carries no metric series

### Requirement: Structured eviction log
Every eviction log line SHALL carry the fields `kind`, `tokens`, and `marginal_tokens`
(plus `score` for score-selected evictions), alongside today's `file`, `reason`, and `bytes`.

#### Scenario: Evict line fields
- **WHEN** a size eviction drops a file
- **THEN** its log line includes `kind`, `tokens`, `marginal_tokens`, `score`, `reason=size`,
  `bytes`, and `file`
