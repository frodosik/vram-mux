## Purpose

The store keeps, in memory, the key chain of every tracked session file and a role
classification (`root`, `last_key`, `prefix_alias`) derived from it, so eviction can judge a
file by its position in its conversation's chain — across restarts, not only within one
process run.

## ADDED Requirements

### Requirement: Chain recorded at commit
The store SHALL record, for every committed session file, the full key chain of the
conversation it was saved for, as an independent copy that later mutation of the caller's key
slice cannot change.

#### Scenario: Commit stores the chain
- **WHEN** a commit indexes a file for key chain `[K0, K1, K2]`
- **THEN** the entry's chain is `[K0, K1, K2]` in order, and mutating the caller's slice afterwards does not change it

#### Scenario: Superseded entry has no chain requirement
- **WHEN** a commit supersedes an older file of the same last key
- **THEN** the superseded entry is dropped with its file as today, and the new entry carries the commit's chain

### Requirement: Chain replayed at startup
The store SHALL rebuild each surviving entry's chain from the `chain.jsonl` side index at
`Load()`, so role classification and eviction score after a restart follow the surviving index.

#### Scenario: Restart continuity
- **WHEN** a store with committed chains is shut down and re-`Load()` from the same folder
- **THEN** every surviving entry's chain matches what it was before the restart, and roles follow the
  surviving index: over the same surviving set the kinds, `ΔT` and victim order are identical
- **AND WHEN** a chain's deepest file was evicted before the restart, its deepest surviving
  checkpoint is indexed in `entries` and scored as a tip — weight 3, full `ΔT`, served unfiltered by
  `Lookup`, and it keeps `--retention-days` instead of `--prefix-retention-hours`, because the
  boundary role only exists while a deeper file of the same chain survives

#### Scenario: Missing own line recovers from a descendant
- **WHEN** a surviving prefix file has no line of its own in `chain.jsonl` (its line was torn or written by an older version) and its key appears at index `idx` inside a surviving descendant line's key chain
- **THEN** the prefix entry's chain is set to a copy of that line's chain up to and including index `idx`

#### Scenario: Legacy file with no chain line
- **WHEN** a tracked file has no chain in memory (legacy file, torn index, adopted file predating chains)
- **THEN** its chain is empty, its marginal value falls back to its full token count, and no eviction path panics

### Requirement: Role classification
The store SHALL classify every tracked file into exactly one role, checked in this order:
`root` when the entry has a chain of 1 or 2 keys AND its token count is below the root ceiling
(the shared opening / compaction root, matching the cache's turn-1/2 root-floor admission:
`len(live) ≤ 2` AND `MinTokens/4 ≤ tokens < MinTokens`; the ceiling is the cache's
`MinTokens`, wired from config into the store); `last_key` when the entry is the last-key entry
of its key in the entries index; `prefix_alias` otherwise. A file with a chain of 1 or 2 keys
whose token count is at or above the ceiling is a turn-2 fork point admitted by the size rule,
not a root, and SHALL NOT get root protection.

#### Scenario: Root role wins over prefix membership
- **WHEN** a 2-key chain file of ~3,300 tokens (below the ceiling) lives in the prefix index
  because conversations grew past it
- **THEN** its role is `root`, not `prefix_alias`

#### Scenario: Turn-2 fork point is not a root
- **WHEN** a 2-key chain file with tokens at or above the root ceiling (e.g. a 20k-token turn-2
  boundary saved by the size rule) lives in the prefix index
- **THEN** its role is `prefix_alias` with weight 1.0, not `root` with weight 10.0

#### Scenario: Tip of a branch
- **WHEN** an entry is the last-key entry for its namespace/fingerprint/key
- **THEN** its role is `last_key`

#### Scenario: Unchained file
- **WHEN** a file has no chain in memory
- **THEN** its role is `last_key` if it is the entries-index entry for its key, otherwise `prefix_alias`

### Requirement: Adopt keeps chains valid
Adopting a legacy file into a namespace SHALL keep its recorded chain usable: chains store
raw message hashes without the namespace prefix, so adoption requires no chain rewrite.

#### Scenario: Adopted file keeps its chain
- **WHEN** a legacy file with a recorded chain is adopted into namespace `ns`
- **THEN** its chain entries still resolve against `ns/fp/key` lookups with zero chain edits

### Requirement: Chain side index compaction
The store SHALL bound the growth of `chain.jsonl` by compacting it during periodic prune
whenever enough chain lines reference files that have been dropped, and SHALL write the
compacted file atomically through the existing `.chain.jsonl.tmp` rename pattern.

#### Scenario: Compaction after many drops
- **WHEN** at least 100 committed files tracked in `chain.jsonl` have since been dropped
- **THEN** the next prune pass rewrites `chain.jsonl` with only the lines of files that are still tracked, through the atomic temp rename, and startup replay behavior is unchanged
