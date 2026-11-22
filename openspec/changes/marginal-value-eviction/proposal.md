# Marginal-Value Eviction for the session store

## Why

Even after chain-wide save gating cuts write frequency by 5–10×, one long parent conversation
(160k–196k tokens) still accumulates ~35–40 intermediate checkpoints (~45–50 GB), and the global
pure-LRU size eviction (`byAge()` in `Prune()` and `Reserve()`) ranks files by last-use time only.
Under the tight `--max-gib=80` budget that makes the worst possible decisions: a brand-new
conversation's redundant intermediate checkpoints (each a ~4k–5k token delta ≈ 3.5 s of prefill for
1.5–2.2 GB) are newer than an older conversation's sole last-key checkpoint (100k tokens ≈ 85 s of
prefill for 1.5 GB), so pure LRU destroys the entire old conversation first while keeping dozens of
low-value fork points of the newer one. One-shot/short-followup 27B reviewer sessions
(~12 GB for 100k tokens ≈ 7 s/GiB) lose to Strata saves at the same age, and a single flat
`--retention-days=7` treats ephemeral fork points identically to conversation tips and compaction
roots. Measured over 11.94 h: 755 evictions, 1.278 TB deleted, 100 % `reason=size`, zero `age`
evictions — the store's whole content turns over in ~47 minutes, and the age rule is dead code.

## What Changes

- Replace pure-LRU size eviction in `Prune()` and `Reserve()` with **Marginal-Value Eviction**:
  every tracked file is ranked by unique tokens lost per GiB if it were deleted (`ΔT / sizeGiB`),
  weighted by role (`root` 10.0, `last_key` 3.0, `prefix_alias` 1.0) and exponential time decay
  (configurable half-life, default 8 h). The lowest score is evicted first.
- **Iterative victim selection**: after each eviction the surviving descendants' marginal token
  values are recomputed, so deleting `K1` doubles `K2`'s `ΔT` and older checkpoints thin
  geometrically instead of a whole chain being wiped.
- Track each file's key chain on `Entry` (`Chain []string`), populated at `Commit()` and replayed
  from `chain.jsonl` at `Load()`, so `ΔT` (unique tokens over the nearest surviving ancestor) is
  computable in memory.
- **Split TTL**: intermediate `prefix_alias` files get a shorter retention (default 48 h,
  `--prefix-retention-hours`); `last_key` and `root` files keep `--retention-days` (default 7 d).
  `0` disables the split.
- Add `--evict-half-life-hours` (default 8; `0` disables age decay).
- **Observability**: new Prometheus counter `vram_mux_evicted_marginal_tokens_total{reason,kind}`,
  structured `slog` evict fields `kind`, `tokens`, `marginal_tokens`, `score`; existing
  `vram_mux_evictions_total{reason}` and `vram_mux_bytes`/`evicted_bytes_total` stay
  backward-compatible.
- Add a bounded `compactChains()` hygiene pass inside `Prune()` once enough chain lines reference
  dropped files, reusing the atomic `.chain.jsonl.tmp` rename.
- **BREAKING (minor, internal API)**: `store.Options.OnEvict` becomes an event callback
  (`func(EvictEvent)`) carrying `Reason`, `Kind`, `Bytes`, `MarginalTokens`, `TotalTokens`,
  `Namespace`. The only external caller (`cmd/vram-mux` → `proxy.Metrics`) moves with it.

## Capabilities

### New Capabilities

- `chain-tracking`: the store keeps each file's key chain in memory, replays it at startup, and
  classifies every tracked file's role (`root`, `last_key`, `prefix_alias`).
- `marginal-eviction`: marginal token-value scoring, iterative victim selection, and role-weighted
  age decay replace pure-LRU ordering in size and disk-floor eviction.
- `split-retention`: role-aware time-to-live — short TTL for intermediate prefix aliases, full
  `--retention-days` for last-key and root files.
- `eviction-observability`: per-kind evicted marginal-token metric, structured eviction log
  fields, and the extended store→proxy eviction event contract.

### Modified Capabilities

None — the repo has no OpenSpec specs yet; the store's existing invariants (`Stats() == disk`,
`entries`/`prefixes` disjointness, `Adopt`, `KeepFingerprint`, `Forget`, `Touch`, non-size
eviction reasons) are compatibility constraints honored by the new capabilities, not requirements
changed by this change.

## Impact

- **Prerequisite**: builds on top of the planned `chain-wide-save-gating` change, where
  `s.entries` and `s.prefixes` are strictly disjoint both at runtime and after `Load()`. The
  role classification, `ΔT` lookup order, and tests assume that disjoint baseline; this change
  must be implemented after it lands.
- **Code**: `internal/store/store.go` (`Entry.Chain`, `entryKind`, `marginalTokens`,
  `evictionScore`, `pickVictim`, `Prune`, `Reserve`, `rebuildChains`, `compactChains`,
  `drop`/`remove` event hook), `internal/proxy/metrics.go` (new counter), `cmd/vram-mux/main.go`
  (two new flags + wiring), tests in `internal/store/store_test.go` and
  `internal/proxy/proxy_test.go`/`multiroute_test.go`, `README.md`, `docs/design.md`.
- **Memory**: ~100–300 files × ~200 hashes × 64 B ≈ 1–4 MB RAM (negligible).
- **Performance**: one in-memory map scan per eviction (<100 µs at 50–300 tracked files); no
  `os.Stat` added to the eviction loop.
- **Non-goals**: no static per-namespace disk floors, no per-model directories, no default
  `--max-gib` change, no on-disk compression/chaining (delta snapshots excluded); 27B reviewer
  survival and root protection emerge from the scoring, not from quotas.
