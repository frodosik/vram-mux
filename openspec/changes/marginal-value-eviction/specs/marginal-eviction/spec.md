## Purpose

Size and disk-floor eviction ranks every tracked session file by the unique tokens (marginal
prefill value) per GiB of disk that would be lost if that one file were deleted, weighted by
file role and exponential age decay, replacing the pure least-recently-used order.

## ADDED Requirements

### Requirement: Marginal token value
For every tracked file the store SHALL compute `ΔT`, the unique tokens lost if that single file
were deleted: the file's token count minus the token count of the nearest surviving ancestor
in its recorded chain (searching ancestors newest-first through both indexes, skipping
ancestors that are gone, are the entry itself, or are not shorter than it). `ΔT` SHALL be
clamped to at least 1. When the file has a chain of at most one key, no chain in memory, or
no surviving usable ancestor, `ΔT` SHALL be the file's full token count (clamped to at least
1), never 0 — an unchained or sole-file entry is never undervalued.

#### Scenario: Intermediate fork point
- **WHEN** a 104,000-token checkpoint has a surviving 100,000-token ancestor in the same chain
- **THEN** its `ΔT` is 4,000

#### Scenario: Sole last checkpoint
- **WHEN** a 100,000-token last-key checkpoint has no surviving ancestor in the store
- **THEN** its `ΔT` is 100,000 — deleting it loses the entire conversation up to that point

#### Scenario: Degenerate equal-token ancestor
- **WHEN** the nearest surviving ancestor has the same token count as the entry
- **THEN** `ΔT` is 1, and the entry scores minimal without producing 0, NaN, or infinite scores

### Requirement: Score and role weights
The store SHALL rank tracked files by `score = (ΔT / sizeGiB) × weight × decay`, higher score
being more valuable to keep, with role weights `root` = 10.0, `last_key` = 3.0,
`prefix_alias` = 1.0, and `decay = 2^(−age/halfLife)` with a configurable half-life
(`--evict-half-life-hours`, default 8, `0` disables decay → `decay = 1.0`); `age` is
`now − last-use`, clamped to 0 when the last-use timestamp is in the future. `sizeGiB` SHALL
be clamped to a 1 MiB floor so zero-byte and tiny files never yield infinite scores.

#### Scenario: Old sole tip beats fresh redundant fork points
- **WHEN** a fresh 4,096-token, 1.6 GiB `prefix_alias` of a new conversation competes with a
  16-hour-old 100,000-token, 1.54 GiB sole `last_key` of an old conversation
- **THEN** the sole tip scores ~19× higher (~48,700 vs ~2,530) and is kept while the fresh
  fork points are evicted first

#### Scenario: Fresh fat reviewer survives Strata saves
- **WHEN** a fresh 100,000-token, 12 GiB `last_key` (27B reviewer) competes with recent
  1.6 GiB `prefix_alias` checkpoints (+4k tokens each)
- **THEN** the reviewer scores ~10× higher (~24,750 vs ~2,530) and survives, preserving the
  follow-up-question path, without any static per-namespace floor

#### Scenario: Stale reviewer yields
- **WHEN** the same 12 GiB `last_key` has aged 24 h (3 half-lives → decay 0.125, score
  ~3,125) and competes with a recent Strata `last_key`
- **THEN** the stale reviewer is evicted first, cleanly reclaiming 12 GiB

#### Scenario: Cheap root survives
- **WHEN** a 3,300-token, 0.05 GiB `root` has aged 24 h
- **THEN** its score (~82,500) keeps it ahead of far larger intermediate prefixes

#### Scenario: Clock skew
- **WHEN** an entry's last-use timestamp is ahead of `now`
- **THEN** age clamps to 0, decay is at most 1.0, and the score stays finite

### Requirement: Iterative victim selection
Size-cap and disk-floor eviction SHALL evict one victim at a time: pick the single lowest-score
tracked file, drop it, then recompute scores for the remaining files before picking the next
victim. A single pre-sorted order SHALL NOT be used.

#### Scenario: Geometric thinning
- **WHEN** a chain `K0 → K1 → K2 → K3` with even 4k-token gaps needs evictions and `K1` is
  the first victim
- **THEN** on the next iteration `K2`'s marginal value is measured against `K0` (8k gap), so
  `K2` is spared and the next victim comes from a denser gap

#### Scenario: No chain wipe
- **WHEN** size eviction runs against a tight cap with several conversations
- **THEN** evictions spread across dense gaps of all conversations rather than deleting every
  file of the single oldest conversation first

### Requirement: Deterministic tie-breaking
When two entries score equal (within `1e-9`), the store SHALL evict first the entry with the
older last-use timestamp, then the lexicographically smaller file name.

#### Scenario: Equal scores
- **WHEN** two entries have identical scores
- **THEN** the older-used one is evicted, and equal-used entries are ordered by file name

### Requirement: Non-size evictions unchanged
Evictions for fingerprint change, superseded commits, duplicates, unreadable or truncated
files, and stale temporaries SHALL keep today's behavior, SHALL work when the entry has no
chain, and SHALL NOT be re-ranked by score.

#### Scenario: Superseded commit
- **WHEN** a growth save supersedes the last-key file of a key
- **THEN** that file is dropped as today, with no score computed

#### Scenario: Load cleanup with nil chain
- **WHEN** startup cleanup drops a legacy or unreadable file whose chain is empty
- **THEN** the drop succeeds, the event fields degrade to zero/unknown, and nothing panics

### Requirement: Reserve contract preserved
`Reserve(need)` SHALL keep its existing failure contract: when `need` exceeds the size cap,
or the free-space floor cannot be met even with every tracked file gone, it returns false and
evicts nothing. When it can make room, victims are picked by lowest score, the free-space
floor case is reported as reason `disk` and the cap case as reason `size`.

#### Scenario: Impossible reserve
- **WHEN** `Reserve` is called with `need > MaxBytes`
- **THEN** it returns false and no file is deleted

#### Scenario: Floor eviction
- **WHEN** the cap is satisfied but the free-space floor is not
- **THEN** lowest-score victims are dropped, reported as `disk`, until the save fits

### Requirement: Index invariants preserved
Marginal-value eviction SHALL preserve the store invariants: `Stats()` equals the folder
(both indexes, every file counted once), `entries` and `prefixes` stay disjoint (baseline of
the prerequisite change), a prefix key never names a deleted file, and victim selection adds
no filesystem calls — it runs purely on in-memory maps (< 100 µs per eviction at 50–300
tracked files).

#### Scenario: Stats equals disk after size eviction
- **WHEN** a prune pass evicts files by score
- **THEN** `Stats()` file count and byte total match the folder contents exactly
