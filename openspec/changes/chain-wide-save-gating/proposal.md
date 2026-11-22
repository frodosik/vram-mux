# Proposal: chain-wide-save-gating

## Why

Measured production on a 24 GiB GPU running Strata (`k8v4`, ~15 KiB/tok) + `llama-server` (`q8_0/q8_0`, ~120 KiB/tok) under an 80 GiB `--max-gib` budget: 795 saves wrote 1.276 TB in 11.94 h (~107 GB/h, ~2.5 TB/day SSD wear); 755 evictions deleted 1.278 TB (100% `reason=size`), turning the whole store over every ~47 minutes. The cause is `Store.Covered()` inspecting only the conversation's own last key: every new turn produces a new terminal hash key, so the same-key gate almost never fires on a growing conversation, and `cache.save()` writes full ~1.6 GB snapshots on switches separated by as few as 34–1,000 tokens — ~1.37 s of blocking save lock and 1.6 GB of disk to avoid ~0.5 s of GPU prefill at ~1,200 tok/s. Two foundational bugs must be fixed before any eviction work (`marginal-value-eviction`) can be built: `Store.rebuildChains()` leaves superseded checkpoints in both `s.entries` and `s.prefixes` after a restart, and `vram_mux_re_prefill_tokens_total` records `len(keys)` (~100 chain keys) instead of prompt tokens, so miss cost is unmeasurable.

## What Changes

- Fix `Store.rebuildChains()` (`internal/store/store.go`): promote superseded ancestor entries to `s.prefixes` in two phases — collect promotions during the `chain.jsonl` replay, then delete them from `s.entries` after the loop — so the runtime disjointness invariant between last-key checkpoints (`entries`) and turn-boundary aliases (`prefixes`) holds identically after restart.
- Fix `vram_mux_re_prefill_tokens_total` (`internal/proxy/cache.go`): the `no_copy` and `restore_failed` miss paths record the estimated prompt token count `len(body) / BodyDivisor` (0 when `BodyDivisor == 0`), never `len(keys)`.
- Add `Store.CoveredChain(namespace, fingerprint, keys, currentTokens, maxGap) bool`: descend the whole key chain from the last key to the root; skip entries deeper than the conversation (`e.Tokens > currentTokens` — a deeper file can never be restored for a shorter prompt); stat each gap-candidate file and drop phantoms (`changed`), continuing the descent; report coverage when a verified ancestor's token gap `currentTokens - e.Tokens` is below `maxGap`. `Covered()` is kept unchanged as the exact-key gate.
- Add trigger-aware chain-wide save gating in `cache.save`: first the existing exact-key `Covered` check (skip reason `on_disk`), then `CoveredChain` (new skip reason `covered_chain`):
  - `switch` / `idle`: `maxGap = max(RegrowTokens, tokens * SaveMinGapPct / 100)`.
  - `yield`: `maxGap = YieldRegrowTokens`; when it is 0, the exact-key gate is the only gate on yield.
- New CLI flags with env vars, matching README conventions: `--save-min-gap-pct` (`SAVE_MIN_GAP_PCT`, default `3`; `0` disables proportional scaling), `--yield-regrow-tokens` (`YIELD_REGROW_TOKENS`, default `1024`; `0` = exact-key gate only on yield). `--regrow-tokens` (default `4096`) stays the base minimum gap.
- Observability: `save skipped` log lines gain `trigger` and `gap` fields; `vram_mux_saves_skipped_total{reason="covered_chain"}` counts chain-wide skips.
- Documentation: README flags table + skip reasons, `docs/design.md` policy and edge-case rows, CHANGELOG entry.
- Non-breaking: no flag renames, no default behavior removal; existing skip reasons (`short`, `on_disk`, `no_room`, `idle_too_long`, `queue_busy`) are unchanged.

## Capabilities

### New Capabilities

- `session-store-index`: the store's two-level index invariants — `entries`/`prefixes` disjointness, restart rebuild from `chain.jsonl`, the prompt-bound rule, `Covered`/`CoveredChain` coverage semantics, and the `Stats() == disk` accounting.
- `session-save-policy`: the cache's save gates — short rule, exact-key gate, chain-wide gate, trigger-aware gap computation, CLI/env configuration, and fail-open behavior.
- `cache-observability`: what the cache records about cost — `vram_mux_re_prefill_tokens_total` as an estimated prompt-token count, skip reasons, and structured log fields.

### Modified Capabilities

None: `openspec/specs/` is empty; this change establishes these three capabilities.

## Impact

- `internal/store/store.go` — `rebuildChains()` two-phase rebuild; new `CoveredChain()` method.
- `internal/proxy/cache.go` — `Policy` gains `SaveMinGapPct`, `YieldRegrowTokens`; `prepare()` prefill metric fix; `save()` chain-wide gate.
- `cmd/vram-mux/main.go` — two new kong flags + env vars, `Validate()` bound checks, `Policy` wiring.
- Tests: `internal/store/store_test.go` (disjointness, `CoveredChain`), `internal/proxy/proxy_test.go` env harness (skip reasons, yield gap, proportional gap, prefill metric).
- Docs: `README.md`, `docs/design.md`, `CHANGELOG.md`.
- Production behavior: fewer saves (SSD wear, save-lock stalls) at the cost of re-prefilling gaps below the configured thresholds; no changes to eviction, caps, quotas, engine configs, or compression.
