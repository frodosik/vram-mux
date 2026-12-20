# Design: chain-wide-save-gating

## Context

See `proposal.md` — Why. The store's runtime invariant (from `internal/store/store.go`'s package doc): `entries` holds last-key checkpoints, `prefixes` holds superseded turn-boundary aliases, they are disjoint, `all()` counts each file once, and `Stats()` equals the disk. `Commit()` maintains disjointness (`delete(s.entries, pid); s.prefixes[pid] = old`); `Load()` + `rebuildChains()` do not: every file lands in `entries`, and the replay copies ancestors into `prefixes` without deleting them, so after a restart intermediate checkpoints live in both maps. `cache.save`'s exact-key gate `Covered(tokens − RegrowTokens)` almost never fires because every turn produces a new last key. The full production measurements behind this are in `docs/disk-cache-brief.md` (written before this change, kept as historical analysis).

## Goals / Non-Goals

**Goals:**
- The entries/prefixes disjointness invariant holds identically after restart, and every index operation (`Lookup`, `Touch`, `Forget`, `Adopt`, `AnyFingerprint`, `Prune`, `Stats`) behaves the same at runtime and after `Load()`.
- `vram_mux_re_prefill_tokens_total` measures estimated prompt tokens on both miss paths.
- A chain-wide gate skips saves whose re-prefill cost is below a trigger-aware token gap, with disk verification strong enough that a phantom ancestor never suppresses a save.
- Every existing safety invariant survives: prompt bound, root floor, fail-open, `Stats() == disk`, existing skip reasons.

**Non-Goals (design-level):**
- Eviction ranking (follow-up `marginal-value-eviction`; its stub directory already exists under `openspec/changes/`).
- Namespace quotas/floors, `--max-gib` default changes, engine configs, delta snapshots, compression, RAM tier.
- Geometric checkpoint density (the brief's Q4) — the linear `max(RegrowTokens, pct)` policy is the launch point; a geometric D is a later tuning, reachable through the same flags.

## Decisions

### D1: `rebuildChains()` is two-phase

```
Phase 1 (replay):  for each valid line l:
    e := entries[l.ns/l.fp/l.Key]; if e == nil || e.Name() != l.Name: line goes
    for each k in l.Keys, k != l.Key:
        pid := l.ns/l.fp/k
        if prefixes[pid] == nil:
            if pe := entries[pid]; pe != nil:
                prefixes[pid] = pe; promoted[pid] = pe
Phase 2 (after the loop):  for pid, pe := range promoted:
    if entries[pid] == pe { delete(entries, pid) }
```

- **Why not delete inside the loop:** `Load()`'s replay looks up `entries[pid]` for every line, including a later line whose own `l.Key` equals a promoted parent `P` (forks from the same turn share `P`). Deleting `P` mid-loop makes that lookup miss `entries` and the line is dropped ("the file is gone") even though the file is on disk. Phase 2 uses pointer equality (`entries[pid] == pe`): `Load()` keeps exactly one entry per key, so the entry promoted by any line is THE entry for that key, and the guard is a cheap safety net, not a disambiguator.
- **Why the `prefixes[pid] == nil` check stays:** the first line that claims a prefix key keeps its entry; later lines sharing the key resolve to the same entry (same pointer), so no overwrite is needed.
- **Key with both a superseded boundary file and a newer file:** `Load()` keeps one file per key (the longer) and removes the other as `duplicate`; the chain line naming the removed file is filtered by `e.Name() != l.Name` at replay. So `prefixes[pid]` points at the surviving entry of that key, never a file that is gone — same as today's `Lookup` behavior for prompt-bound aliases. **Visible startup effect:** at runtime `entries[K]` (last-key file) and `prefixes[K]` (turn boundary) can coexist with two files (`TestEvictingATurnBoundaryKeepsTheLastKeyFileOfTheSameKey`); after startup the shorter file is gone as `duplicate`, `entries[K]` is empty, and `prefixes[K]` points at the surviving entry. `Lookup`'s prompt bound still applies to the alias.
- **Legacy lines:** a chain line with `Namespace: ""` rebuilds aliases keyed in namespace `""` only; `Adopt` re-keys those aliases by pointer when the file moves into a namespace (`store.go` `Adopt` re-key loop), so restart parity holds for legacy files too.
- **Alternative considered:** record promotions and replay the deletion inside the loop with a post-lookup repair — rejected: strictly more complex, same outcome.
- **Verification:** `Stats()` is unchanged by the move (`all()` dedups by pointer: a file in both maps counted once; after the move, in `prefixes` only, counted once). `Covered` keeps firing for last-key conversations: it consults `entries` then `prefixes`. `Adopt` re-keys prefix aliases by pointer, already handling prefix entries. `Touch`/`Forget` already look in both maps.

### D2: `CoveredChain` scans the full chain, stats only gap candidates

```
func (s *Store) CoveredChain(namespace, fingerprint string, keys []string, currentTokens, maxGap int) bool
```

- Guards: `len(keys) == 0 || currentTokens <= 0 || maxGap <= 0` → false.
- For `i` from `len(keys)-1` down to `0`: `id := ns+"/"+fp+"/"+keys[i]`; `e := entries[id]`; if nil, `e := prefixes[id]`; if nil, continue.
- Prompt bound: `e.Tokens > currentTokens` → continue. A file deeper than the conversation can never be restored for it (engine reuses a restore only when `live ≤ prompt`), and must never suppress the save.
- Gap check **before** any syscall: `currentTokens - e.Tokens >= maxGap` → continue.
- Then `os.Stat`: missing or `info.Size() != e.Size` → `s.drop(e, "changed")` and continue, so an indexed entry whose file is gone never blocks a save.
- Verified candidate within the gap → `return true`.
- Descent continues past a deep file and past an out-of-gap key: coverage is decided by any valid in-gap ancestor; the scan never assumes token counts rise along the chain.
- **Why scan all keys and not stop at the first valid ancestor outside the gap:** token counts along the chain are not guaranteed monotonic — for llama routes `tokens` is a body estimate, so a later key's entry can be shallower than an earlier one. The full scan is `len(keys)` map lookups (≤ ~407, nanoseconds); `os.Stat` fires only for candidates inside the gap, typically 0–2 per call. An early stop is a micro-optimization with a correctness cost — rejected.
- `Covered()` is kept unchanged (4 tests, README, brief cite it); `cache.save` runs the exact-key gate first so `reason="on_disk"` keeps its meaning for same-key regrow. `CoveredChain` is additive; no deprecation.

### D3: Trigger-aware gap in `cache.save`

- `maxGap` by trigger: `yield` → `YieldRegrowTokens`; `0` → skip the chain gate entirely (exact-key `Covered` stays, = today's yield behavior). `switch`/`idle`/other → `max(RegrowTokens, tokens * SaveMinGapPct / 100)`; `SaveMinGapPct 0` → base floor.
- Gate order in `save`: `short` (unchanged, reads the engine's own count) → exact-key `Covered(ns, fp, keys, tokens − RegrowTokens)` → `on_disk` → `CoveredChain(ns, fp, keys, currentTokens, maxGap)` → `covered_chain` → `Reserve` → engine save. The gate order is why the root floor still works: a root turn has no shallower ancestor with a file, so `CoveredChain` returns false and the save runs. `parks` is decided in `prepare` before `save`; `idle_too_long` and `queue_busy` are checked in `idleSave` before `save` is called, so a 40k idle conversation is skipped by the idle cap and never reaches the chain gate. An unknown trigger (the harness uses `"test"`) falls in the switch/idle base-gap bucket.
- `skip()` gains `trigger` and `gap` log fields: `c.skip(reason, tokens, trigger, gap)`; `save`-path calls pass the effective gap, `queue_busy`/`idle_too_long`/`parks` pass their trigger context (idle/switch) with gap 0. The structured log line becomes `save skipped reason=... trigger=... gap=... tokens=...`.
- **Why `max(RegrowTokens, pct)` and not pure geometric spread:** the engine's `--prompt-cache-spread` is the model, but geometric gaps need a per-conversation checkpoint-density state the store doesn't have. The linear floor + gentle pct slope captures the same intent (bigger context → slightly bigger gaps: 40k→4,096, 100k→4,096, 160k→4,800, 196k→5,880) with two numbers an operator can reason about. A geometric D is an open tuning (see below).
- **Why yield gets its own number:** a yield always loses the live slot (llama unloads; Strata's live conversation is dropped), so the yield save's value is higher than a switch-away save when the conversation will be resumed soon; a tighter gap (1,024) keeps sub-second re-prefills safe. Example: +300 tokens → skip (0.25 s prefill vs 1.37 s save + 1.6 GB); +1,500 → save.

### D4: `prepare()` computes the prompt estimate once

- `promptEst := len(body) / BodyDivisor` (0 when `BodyDivisor == 0`) is computed once, reused for the `live` estimate, the `Lookup` bound `m`, and `c.m.prefill(promptEst)` on `no_copy` and `restore_failed`. Verified by grep: `Metrics.prefill` has exactly these two callers; no other site passes `len(keys)`.
- When `promptEst == 0` (no estimate, or a body smaller than the divisor), `prefill(0)` is a no-op add — the counter stays honest instead of recording ~100 chain keys.

### D5: Flags and validation

- Kong fields follow the existing conventions exactly:
  - `SaveMinGapPct int \`name:"save-min-gap-pct" env:"SAVE_MIN_GAP_PCT" default:"3" help:"…"\``
  - `YieldRegrowTokens int \`name:"yield-regrow-tokens" env:"YIELD_REGROW_TOKENS" default:"1024" help:"…"\``
- `Validate()` adds `c.SaveMinGapPct < 0 || c.YieldRegrowTokens < 0` to the existing sizes-and-limits check (both may be 0); wording updated to list them alongside `--regrow-tokens`.
- `Policy` gains the two fields; `cmd/vram-mux` wires them at the existing `proxy.Policy{…}` construction.
- **Rollback knob:** `--regrow-tokens 0 --save-min-gap-pct 0` gives `maxGap = 0` → the chain gate is disabled for switch/idle, and `--yield-regrow-tokens 0` restores today's yield gate. **Stated coupling:** `--regrow-tokens 0` also tightens the exact-key gate `Covered(tokens − RegrowTokens)` to exact-match, so the full-disable combination is not identical to today's exact-key looseness — the exact-key gate almost never fires today, which is why this is an acceptable rollback. No code rollback needed.

### D6: Test seams

- `internal/store/store_test.go` (store package): `TestRebuildChainsDisjoint` (chain `K0→K1→K2` + fork `K0→K1→K2b`, reload, assert `K0`/`K1` prefix-only, `K2`/`K2b` entry-only, `Stats() == disk`), `TestCoveredChain` (within gap; beyond gap; `Tokens > currentTokens` ignored; missing/modified file dropped and descent continues; namespace/fingerprint isolation), plus a shared-parent multi-line replay case, and the restart round-trip for `Lookup`/`Touch`/`Forget`/`Adopt`/`AnyFingerprint` parity.
- `internal/proxy/proxy_test.go` env harness (`setupCap`/`oneRoute`/`stratatest`): switch after small growth skips with `reason=covered_chain` in the log buffer; yield honors `YieldRegrowTokens`; proportional gap at high token counts; `re_prefill_tokens_total` read from the registry counter (testutil) increments by the body estimate, not `len(keys)`.
- **Harness adaptation for the existing suite (blocker from review):** `setupCap` builds `Policy{… RegrowTokens: 4096 …}` with the new fields at zero, so `maxGap = 4,096` fires the chain gate in existing tests. `TestIdleSave` (growth 2,000 past a 20,000 checkpoint is skipped, `saves != 1` fails) and `TestCacheSaveKeepsTheFolderMatchingTheIndex` (`c.save(..., "test")` at gap 0, `seen < 90` fails) must set the policy explicitly: full chain-gate off requires `RegrowTokens: 0` + `SaveMinGapPct: 0` + `YieldRegrowTokens: 0` (per the D5 coupling), not just zeroed new fields. `TestForkHandoffGrownParent` sits exactly at the 4,096 boundary (`>=` → saved) and must keep asserting the save fires at the boundary. Pin the boundary rule in tests: growth == `maxGap` is saved.
- `cmd/vram-mux/main_test.go` `TestConfig` (exists): extend with defaults `3`/`1024`, env `SAVE_MIN_GAP_PCT`/`YIELD_REGROW_TOKENS` parsed, flag-beats-env, and the negative-parse rejection loop for both flags.
- `make test` (`gofmt`, `go vet`, `go test -race -count=1`) and `make lint` (golangci-lint v2.12.2) gate the implementation.

## Risks / Trade-offs

- [Skipped save → a fork landing between the ancestor and the current turn pays a re-prefill] → bounded by `maxGap` (default ≤ 4,096 tokens ≈ 3.5 s at 1,200 tok/s for sub-160k contexts; 5,880 at 196k), against 1.37 s blocking save + 1.6 GB per skipped write; flags go to 0 to disable per trigger.
- [`tokens` for llama routes is a body estimate, not the engine count] → gap decisions shift with estimate error (~bytes/4); the `RegrowTokens` floor and the 4 KB..256 KB bpt clamp bound the effect; saves themselves stay keyed by the engine's own count.
- [Estimate non-monotonicity along the chain] → the full `O(len(keys))` scan handles it; stat is paid only for in-gap candidates.
- [A deeper ancestor file cannot cover a shorter conversation (20k sharing a root with 116k)] → prompt-bound rule tested; `Covered`'s last-key contract unchanged.
- [Phantom ancestor (externally deleted) suppresses a save] → stat-verify + `drop(e, "changed")` + continue descent; the conversation is saved.
- [Root/compaction chains lose their file] → root floor rule untouched; a root has no ancestors, so the chain gate can never fire on it.
- [Two-phase rebuild drops a live last-key entry] → phase 2 deletes only entries pointer-equal to the promoted entry, after the replay; `Stats()` parity with disk asserted in tests.
- [Yield skips a save the card loses at unload] → accepted by design: loss ≤ `YieldRegrowTokens` tokens (0.85 s at 1,200 tok/s default), and `YieldRegrowTokens 0` restores today's always-save-except-exact-key behavior.

## Migration Plan

1. Land the store fix + `CoveredChain` + metric fix + flags with production defaults; deploy via the existing systemd unit (README run section).
2. Watch `vram_mux_saves_skipped_total{reason="covered_chain"}`, `vram_mux_saved_bytes_total` per hour, `vram_mux_re_prefill_tokens_total` for a workload day.
3. Tune `SAVE_MIN_GAP_PCT` / `YIELD_REGROW_TOKENS` per the observed prefill-vs-write trade. Rollback without redeploy: set `--save-min-gap-pct 0 --regrow-tokens 0` (switch/idle gate off) and `--yield-regrow-tokens 0` (yield gate off).
4. Restart at will: the rebuild fix makes the restart the safe moment, not a corruption risk.

## Open Questions

- The right geometric D (gaps 2k/4k/8k/16k back from the end, mirroring `--prompt-cache-spread`) vs the linear pct slope — answerable from `covered_chain` skip data after deployment; it changes flag values, not the spec.
- Values for `SAVE_MIN_GAP_PCT` and `YIELD_REGROW_TOKENS` beyond the defaults on the production workload — measurable from the acceptance counters.
