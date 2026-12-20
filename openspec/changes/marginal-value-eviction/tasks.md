## 1. Prerequisite and chain tracking

- [x] 1.1 Confirm `chain-wide-save-gating` is merged and `s.entries`/`s.prefixes` are strictly
      disjoint at runtime and after `Load()`; verify by running its disjointness test plus
      `TestPrefixIndexSurvivesCommitsAndRestart`
- [x] 1.2 Add `Chain []string` to `store.Entry`; `Commit()` stores a defensive copy of `keys`;
      verify with a test mutating the caller's slice after `Commit` and asserting the entry's
      chain is unchanged
- [x] 1.3 `rebuildChains()` restores `e.Chain = l.Keys` per surviving line, plus the descendant
      fallback (`pe.Chain = copy(l.Keys[:idx+1])` when `pe` has no chain and appears at `idx`
      in a surviving line), applied **after** the prerequisite's two-phase promotion so
      "prefix entry" means the final disjoint index; verify with a torn-own-line fixture that
      reloads and asserts the prefix entry's chain
- [x] 1.4 Add `entryKind(e)` (root = `len(Chain) ≤ 2 && Tokens < RootMaxTokens` first, then
      last-key map identity, else prefix_alias) and `marginalTokens(e)` (backward ancestor
      walk, clamp ≥ 1, full-token fallbacks); verify with unit tests for root-in-prefixes
      (~3.3k tokens), a 2-key `≥ RootMaxTokens` turn-2 boundary in `prefixes` classified
      `prefix_alias`, sole tip, equal-token ancestor, nil-chain entry

## 2. Scoring and iterative eviction

- [x] 2.1 Add `EvictHalfLife` and `RootMaxTokens` to `store.Options` (half-life default 8 h,
      ≤ 0 → decay 1.0; `RootMaxTokens` wired from `cfg.MinTokens` in `main.go`) and
      `evictionScore(e, now)` (weights 10/3/1, sizeGiB ≥ 1 MiB clamp, age ≥ 0 clamp,
      `score = ΔT/GiB × w × decay`); verify the five sanity numbers from design.md in a table
      test
- [x] 2.2 Add `pickVictim(now)` returning the minimum `(score, Used, Name())` entry, tie-break
      within 1e-9; verify with equal-score fixtures asserting older-then-lexicographic order
- [x] 2.3 Rewrite the `Prune()` size pass to iterative `pickVictim` +
      `dropWithMeta(v, "size", kind, deltaT, score)`; verify `TestMarginalEvictionProtectsOldLastKeyOverNewPrefixes`
      (old sole 100k tip survives, new fork points go first) and
      `TestMarginalEvictionGeometricThinning` (after evicting K1, K3 goes before K2)
- [x] 2.4 Rewrite the `Reserve(need)` size/disk loop to iterative `pickVictim` with `disk`/`size`
      reasons, keeping the pre-check (impossible `need` → false, nothing evicted); verify
      `TestDiskFloorWins` and `TestCapAndLRU` pass unchanged — unchained files share one score, so
      the oldest wins by the tie-break, and `TestMarginalEvictionGeometricThinning` is the fixture
      that proves the score, not LRU, picks the victim; an impossible-reserve test
- [x] 2.5 Verify `TestMarginalEviction27BReviewerLifecycle` (fresh 12 GiB tip survives 1.6 GiB
      Strata forks; 24 h stale tip loses to a recent Strata `last_key`) and
      `TestMarginalEvictionProtectsChainRoot`

## 3. Split TTL

- [x] 3.1 Add `PrefixMaxAge` to `store.Options`; prepend the role-aware age pass to the
      `Prune()` rewritten in 2.3 (final `Prune` = age pass then iterative size pass): `byAge()`
      scan, `ttl = PrefixMaxAge` only when `kind == "prefix_alias" && PrefixMaxAge > 0 &&
      (MaxAge <= 0 || PrefixMaxAge < MaxAge)`, drop reason `age`, size pass second; verify
      `TestSplitTTL`: 48 h prefix pruned with `age`, 48 h `last_key`/`root` survive to 7 d,
      `PrefixMaxAge=0` falls back to `MaxAge`

## 4. Event hook, metrics, flags

- [x] 4.1 Replace `store.Options.OnEvict func(reason, bytes)` with
      `OnEvict func(EvictEvent{Reason,Kind,Bytes,MarginalTokens,TotalTokens,Namespace})`;
      change `remove()` to carry the event meta and update all four direct call sites —
      `Load`'s `stale_temporary`, `unreadable`, `duplicate` and `Commit`'s `not_indexed` pass
      zero `Kind`/`MarginalTokens`, `dropWithMeta` passes real meta; move `cmd/vram-mux/main.go`
      and `proxy.Metrics.Evicted` to the new signature; verify `grep -rn OnEvict` shows exactly
      one caller pair, `grep -n 's.remove(' store.go` shows every site passing an event, and
      the compile passes
- [x] 4.2 Add `vram_mux_evicted_marginal_tokens_total{reason,kind}` to
      `internal/proxy/metrics.go`, keeping `evictions_total{reason}` and
      `evicted_bytes_total{reason}` unchanged; verify a metrics test increments the new counter
      by ΔT for a size eviction and the existing counters by 1 file / N bytes
- [x] 4.3 Enrich the `slog` `evict` line with `kind`, `tokens`, `marginal_tokens`, `score`;
      verify the log fields in a store test capturing records
- [x] 4.4 Add `--prefix-retention-hours` (`PREFIX_RETENTION_HOURS`, default 48) and
      `--evict-half-life-hours` (`EVICT_HALF_LIFE_HOURS`, default 8), validated positive-or-zero
      in `config.Validate`, wired into `store.Options`; verify `TestConfig` covers defaults,
      env names, and `0` values

## 5. chain.jsonl hygiene

- [x] 5.1 Add `s.droppedSinceCompact` counter and `compactChains()` called from `Prune()` when
      ≥ 100, rewriting `chain.jsonl` with only surviving lines through the atomic
      `.chain.jsonl.tmp` rename; verify a test that drops > 100 files, triggers prune, and
      asserts the file contains exactly the surviving lines and `Load()` replays the same prefix
      index

## 6. Restart continuity, invariants, docs

- [x] 6.1 `TestMarginalEvictionSurvivesRestart`: commit chains, reload via `Load()`, assert
      `entryKind`, `marginalTokens` and victim order match pre-restart over the same surviving set;
      assert the tip-death re-roll — the deepest surviving checkpoint scores as `last_key` with full
      `ΔT`, keeps `MaxAge` (not `PrefixMaxAge`) past `--prefix-retention-hours`, and is served
      unfiltered by `Lookup` for a prompt bound below its tokens; assert `Stats() == disk` after every
      eviction path
- [x] 6.2 Non-score paths: fingerprint, superseded, duplicate, unreadable, truncated,
      stale_temporary, adopt, changed, not_indexed, restore_failed — confirm no panic with nil
      chains and events carry zero kind/marginal; verify existing store/proxy tests pass
      unchanged plus one new nil-chain fixture
- [x] 6.3 Update `README.md` (Configuration table rows for the two flags, Observability section
      for the new metric) and `docs/design.md` (eviction ranking section replacing LRU
      wording; edge-case table rows for split TTL, chain tracking, restart continuity); verify
      every flag name and metric name in the docs matches the code
- [ ] 6.4 Full gate: `make test` (gofmt, go vet, `go test -race`) and `make lint` pass; live-box
      smoke: restart `vram-mux` with defaults and check
      `vram_mux_evicted_marginal_tokens_total{reason,kind}` appears on `/metrics` with size
      evictions choosing `prefix_alias` first
