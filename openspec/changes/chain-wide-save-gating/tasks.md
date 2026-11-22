# Tasks: chain-wide-save-gating

## 1. Store index: rebuild disjointness (fix first, everything builds on it)

- [x] 1.1 Rewrite `rebuildChains()` in `internal/store/store.go` to the two-phase design (D1): collect `prefixes[pid] = pe` + `promoted[pid] = pe` during the `chain.jsonl` replay, then `delete(s.entries, pid)` after the loop when `s.entries[pid] == pe`; keep the torn-line and `e.Name() != l.Name` filters and the atomic chain rewrite
- [x] 1.2 Add `TestRebuildChainsDisjoint` in `internal/store/store_test.go`: commit chain `K0→K1→K2` plus fork `K0→K1→K2b`, reload from disk, assert `K0`/`K1` are prefix-only, `K2`/`K2b` entry-only, and `Stats()` equals disk exactly — verify with `go test -race ./internal/store`
- [x] 1.3 Add a shared-parent replay test: several fork lines with the same parent key, one line whose own last key equals a promoted parent; assert no line is dropped and every lookup resolves — verify with `go test -race ./internal/store`
- [x] 1.4 Add a restart-parity test: `Lookup`, `Touch`, `Forget`, `Adopt`, `AnyFingerprint`, `Prune`, `Stats` behave identically for the same folder before and after restart, per the existing `TestGrowthAcrossTurnBoundariesSurvivesRestart` pattern — verify with `go test -race ./internal/store`
- [x] 1.5 Add the coexistence and legacy fixtures: chain line naming a removed duplicate, key K with a surviving 20,000-token file → `prefixes[K]` points at the surviving entry, `entries[K]` absent, `Stats() == disk`, `Lookup` skips K at prompt 12,000 and finds it at 25,000; a chain line with `Namespace: ""` aliases only the legacy index, and `Adopt` re-keys the alias with the entry — verify with `go test -race ./internal/store`

## 2. Store method: `CoveredChain`

- [x] 2.1 Add `CoveredChain(namespace, fingerprint string, keys []string, currentTokens, maxGap int) bool` (D2): guards on empty keys / `currentTokens ≤ 0` / `maxGap ≤ 0`; descend last key → root; `entries` then `prefixes`; prompt bound `e.Tokens > currentTokens` → continue; gap check `currentTokens − e.Tokens ≥ maxGap` → continue (no stat); `os.Stat` verify, `drop(e, "changed")` on missing/size-change and continue; return true on a verified in-gap candidate. `Covered()` stays unchanged
- [x] 2.2 Add `TestCoveredChain` in `internal/store/store_test.go`: ancestor within gap → true; beyond gap → false; `Tokens > currentTokens` ancestor ignored → false; growth exactly == `maxGap` → false (saved); missing/size-changed ancestor dropped and descent continues → false, file gone from disk; namespace/fingerprint isolation respected; **continuation fixtures**: root file 116,000 + parent file 100,000, child 100,800, `maxGap` 4,096 → **true** via the parent, root never counted; a non-monotonic chain (shallower key's file deeper than a deeper key's file) with the in-gap candidate at the shallower key → true — verify with `go test -race ./internal/store`

## 3. Proxy: `re_prefill_tokens_total` fix

- [x] 3.1 In `cache.prepare()` (`internal/proxy/cache.go`), compute `promptEst = len(body) / BodyDivisor` once (0 when `BodyDivisor == 0`), reuse it for the live estimate and the `Lookup` bound, and call `c.m.prefill(promptEst)` on the `no_copy` and `restore_failed` paths; grep all `prefill(` callers to confirm no other site passes `len(keys)`
- [x] 3.2 Add a proxy test in `internal/proxy/proxy_test.go` (env harness): a keyed miss with a known body adds the body estimate to `re_prefill_tokens_total` (read the counter from the registry), not `len(keys)`; `BodyDivisor 0` adds 0 — verify with `go test -race ./internal/proxy`

## 4. Proxy: trigger-aware chain-wide gating

- [x] 4.1 Add `SaveMinGapPct` and `YieldRegrowTokens` to `proxy.Policy`; compute `maxGap` in `cache.save` per D3 (yield → `YieldRegrowTokens`, 0 = exact-key gate only; switch/idle/other → `max(RegrowTokens, tokens × SaveMinGapPct / 100)`)
- [x] 4.2 Extend `c.skip()` to log `trigger` and `gap` fields, wire the gate order in `save` (short → `Covered` exact-key `on_disk` → `CoveredChain` `covered_chain` → reserve), passing `covered_chain` to `c.m.skipped` — verify the `save skipped` log line carries `reason`, `trigger`, `gap`, `tokens`
- [x] 4.3 Add proxy tests in `internal/proxy/proxy_test.go` (env harness, log-buffer assertions as `idle_too_long` tests do): switch after small growth skips with `reason=covered_chain`; switch after growth past the gap saves; growth exactly == `maxGap` saves; yield uses `YieldRegrowTokens` (300 skip / 1,500 save); `SaveMinGapPct` scales the gap at 196k tokens; `SaveMinGapPct 0` keeps the floor; `YieldRegrowTokens 0` = exact-key gate only; an unknown trigger (`"test"`) gets the base-gap bucket; root turn (~3,300 tokens, ≤ 2 keys) and the compaction root (20k session, 3,300-token root, gap 16,700) still save; idle above `MaxIdleSaveTokens` is `idle_too_long`, never `covered_chain`; the exact-key gate wins first — a file at the last key within `RegrowTokens` skips as `on_disk` and no `covered_chain` sample fires for that growth; `restore_failed` adds the prompt estimate to `re_prefill_tokens_total` (fork behind a saved prefix, engine rejects the restore); the yield gate runs through the production path — `multiroute_test.go` `TestYieldGateUsesYieldRegrowTokens`: swap-away 300 past the file writes nothing, 1,800 past writes the file (`SaveLive`, tokens from the engine's live count) — verify with `go test -race ./internal/proxy`
- [x] 4.4 Adapt the existing suite to the gate (blocker from review): set `SaveMinGapPct`/`YieldRegrowTokens` explicitly per test, and use the full chain-gate-off combination (`RegrowTokens: 0` + `SaveMinGapPct: 0` + `YieldRegrowTokens: 0`) wherever a test relies on sub-gap saves firing; re-run and re-assert `TestIdleSave` (22,000 past a 20,000 checkpoint), `TestCacheSaveKeepsTheFolderMatchingTheIndex` (`c.save(..., "test")` per turn boundary), and `TestForkHandoffAt32k` (boundary 104,096 − 100,000 == 4,096 must keep saving) — verify with `go test -race ./internal/proxy`

## 5. CLI flags

- [x] 5.1 Add kong fields `--save-min-gap-pct` (`SAVE_MIN_GAP_PCT`, default 3) and `--yield-regrow-tokens` (`YIELD_REGROW_TOKENS`, default 1024) in `cmd/vram-mux/main.go`, wire them into `proxy.Policy`, and add `c.SaveMinGapPct < 0 || c.YieldRegrowTokens < 0` to `Validate()`; update the shared error string to the exact target: "sizes, limits and timeouts must be positive (--min-free-mib, --idle-save-s, --regrow-tokens, --max-resident-streak, --vram-margin-mib, --body-divisor and --gpu-index may be -1; --save-min-gap-pct and --yield-regrow-tokens may be 0)" — verify `./vram-mux --help` lists both and a negative value fails startup validation
- [x] 5.2 Extend `cmd/vram-mux/main_test.go` `TestConfig` (it exists, with the `t.Setenv` + flag-precedence + negative-parse pattern): assert defaults `3`/`1024`, `SAVE_MIN_GAP_PCT`/`YIELD_REGROW_TOKENS` env parsed, flag-beats-env, and add both flags to the negative-rejection loop — verify with `go test -race ./cmd/vram-mux`

## 6. Documentation

- [x] 6.1 Update `README.md`: flags table rows for `--save-min-gap-pct` and `--yield-regrow-tokens`, the `covered_chain` skip reason, the chain-wide gate description in the cache policy section, `vram_mux_saves_skipped_total{reason}` label list, and a note on the `--regrow-tokens` row that setting it to `0` tightens the exact-key gate to exact-match (D5 coupling)
- [x] 6.2 Update `docs/design.md`: add edge-case rows (Load disjointness replay, ancestor coverage gate incl. deep ancestor / phantom ancestor / yield gaps, prefill counting) with test names, matching the existing table format
- [x] 6.3 Add a `CHANGELOG.md` entry under Unreleased (fixed: rebuildChains disjointness, re-prefill metric; added: chain-wide gating + flags); `docs/disk-cache-brief.md` stays as historical analysis

## 7. Verification

- [x] 7.1 `make test` green (gofmt, `go vet`, `go test -race -count=1 ./...`) and `make lint` green (golangci-lint v2.12.2)
- [ ] 7.2 Production acceptance: deploy defaults, watch one workload day — `vram_mux_saves_skipped_total{reason="covered_chain"}` fires, hourly `vram_mux_saved_bytes_total`/`vram_mux_saves_total` rate drops vs the 107 GB/h baseline, and the skipped growth reads as prompt tokens − restored tokens on successful restores (`restore` log line, `/requests`); `vram_mux_re_prefill_tokens_total` measures misses only and stays flat under gating
- [ ] 7.3 Restart the live service once and confirm `Stats()` (`vram_mux_files`/`vram_mux_bytes`) matches `ls` of the session folder after `Load()`, proving the rebuild fix on real data
