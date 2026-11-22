## Purpose

Defines when the cache saves a conversation to disk: the short rule and root floor, the exact-key gate, the new chain-wide gate with trigger-aware token gaps, and the operator configuration (flags, env vars, defaults) that tunes them.

## ADDED Requirements

### Requirement: Save gates run in order
Before writing a snapshot, the cache SHALL check, in order: the short rule, the exact-key gate, the chain-wide gate, and disk capacity. The first gate that passes determines the skip reason. The existing reasons `short`, `on_disk`, `no_room`, `idle_too_long`, `queue_busy`, and `parks` keep their meanings, and the chain-wide gate reports `covered_chain`. The idle guards `idle_too_long` and `queue_busy` run in the idle-save path before `save` is called: a background idle save of a conversation above `MaxIdleSaveTokens` is skipped as `idle_too_long` and never reaches the chain-wide gate.

#### Scenario: Exact key on disk wins
- **WHEN** a conversation's own last-key file is within `RegrowTokens` tokens behind it
- **THEN** the save is skipped with reason `on_disk`, before any chain-wide check

#### Scenario: Idle save above the idle cap never sees the chain gate
- **WHEN** a background idle save is considered for a conversation above `MaxIdleSaveTokens`
- **THEN** it is skipped with reason `idle_too_long`, not `covered_chain`

#### Scenario: Short conversation, root floor preserved
- **WHEN** the first turn boundary of a chain carries at least `MinTokens/4` tokens and has at most 2 keys
- **THEN** it is saved (the chain-wide gate has no ancestor to suppress it)
- **AND** a conversation of fewer than `MinTokens/4` tokens, or a mid-chain conversation below `MinTokens`, stays skipped as `short`

#### Scenario: Compaction root still saves
- **WHEN** a 20,000-token compacted conversation shares only its chain root, a 3,300-token file (gap 16,700, above any configured gap)
- **THEN** the chain-wide gate reports not covered and the root is saved

### Requirement: Chain-wide gate skips low-ROI saves
For every save trigger, after the exact-key gate, the cache SHALL skip the save when the store reports chain-wide coverage for the conversation's key chain within the trigger's maximum gap: an ancestor checkpoint exists on disk, no deeper than the conversation, within that gap. When the gate does not fire, the save proceeds as today, under the save lock, with reserve and commit unchanged.

#### Scenario: Ephemeral subagent fork on a switch
- **WHEN** a subagent forks from a parent checkpoint at 100,000 tokens, grows 800 tokens, finishes, and the card switches back to the parent
- **THEN** the subagent's save is skipped with reason `covered_chain` (gap 800 < base gap 4,096), and no snapshot is written for the dead child

#### Scenario: Growing conversation is still saved
- **WHEN** a conversation grows 5,000 tokens past the deepest checkpoint in its chain, with base gap 4,096
- **THEN** the save runs: every gap threshold is exceeded

#### Scenario: Yield after tiny growth
- **WHEN** a conversation grows 300 tokens and the arbiter yields the card to another route, with `YieldRegrowTokens` 1,024
- **THEN** the yield save is skipped (re-prefilling 300 tokens costs far less than writing the snapshot)

#### Scenario: Yield after large growth
- **WHEN** a conversation grows 1,500 tokens and the card is yielded, with `YieldRegrowTokens` 1,024
- **THEN** the yield save runs (gap ≥ 1,024)

### Requirement: Trigger-aware maximum gap
The maximum gap SHALL be computed per trigger. For `switch`, `idle`, and any other trigger — including a harness trigger such as `test` — the gap is `max(RegrowTokens, tokens × SaveMinGapPct / 100)`, a floor of `RegrowTokens` (4,096 by default) that scales gently with context length. For `yield`, the gap is `YieldRegrowTokens` (1,024 by default), tighter because a yield always loses the live slot. With `YieldRegrowTokens` 0, the exact-key gate is the only gate on yield. With `SaveMinGapPct` 0, the switch/idle gap stays at the base `RegrowTokens` floor. A gap of 0 disables the chain-wide gate for that trigger; for switch/idle that requires `RegrowTokens` 0 as well, which also tightens the exact-key gate to exact-match.

#### Scenario: Proportional gap at long context
- **WHEN** a switch-away conversation is 196,000 tokens with `SaveMinGapPct` 3 and base 4,096
- **THEN** the maximum gap is 5,880, so a 4,500-token growth is skipped as `covered_chain`
- **AND** at 40,000 tokens the same conversation keeps the 4,096 floor

#### Scenario: Yield gate tighter than switch gate
- **WHEN** a conversation grows 1,500 tokens past its deepest ancestor checkpoint, and the card is yielded, and separately a switch-away happens for the same growth, with `YieldRegrowTokens` 1,024 and base gap 4,096
- **THEN** the yield save runs (gap 1,500 ≥ 1,024), because the yield gate fires at a smaller growth
- **AND** the switch save is skipped as `covered_chain` (gap 1,500 < 4,096 floor), because the switch gate keeps the wider gap

### Requirement: Operator configuration
The cache policy SHALL expose the gap tuning as flags with env vars, matching the existing conventions: `--save-min-gap-pct` (`SAVE_MIN_GAP_PCT`, integer percent, default `3`, `0` disables proportional scaling) and `--yield-regrow-tokens` (`YIELD_REGROW_TOKENS`, default `1024`, `0` = exact-key gate only on yield), alongside the reused `--regrow-tokens` (`REGROW_TOKENS`, default `4096`). Negative values for the new flags MUST be rejected at startup validation. Setting `--regrow-tokens 0` disables the switch/idle chain gate **and** tightens the exact-key gate to exact-match (a last-key file must be at least the conversation's own token count); operators must know that coupling.

#### Scenario: Defaults change nothing an operator must set
- **WHEN** vram-mux starts with no new flags
- **THEN** the gaps are base 4,096, percent 3, and yield 1,024

#### Scenario: Negative flag rejected
- **WHEN** `--save-min-gap-pct` or `--yield-regrow-tokens` is negative
- **THEN** startup validation fails with the sizes-and-limits error

#### Scenario: Full disable
- **WHEN** `--regrow-tokens 0` and `--save-min-gap-pct 0` and `--yield-regrow-tokens 0` are set
- **THEN** the chain-wide gate is off for every trigger, and the exact-key gate requires the last-key file to be at least the conversation's token count

### Requirement: Fail-open preserved
The cache SHALL treat a chain-wide skip as a decision that affects speed only: any error in the gate, a store that reports nothing, a request that cannot be keyed, and every engine failure MUST leave the request flowing to the engine unchanged, exactly as today — the cache never blocks, delays, or refuses a request.

#### Scenario: Store reports no coverage
- **WHEN** chain-wide coverage is asked for a chain with no files indexed
- **THEN** the gate returns not-covered and the save proceeds normally

#### Scenario: Gate adds no latency to the request
- **WHEN** a keyed request runs through the cache
- **THEN** the chain-wide gate performs no disk reads for candidates outside the gap, and the request reaches its engine as before
