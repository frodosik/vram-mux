## Context

See `proposal.md` — Why. Design-level constraints from the code as it stands:

- `Store` is two indexes (`entries` for last keys, `prefixes` for turn boundaries) plus
  `chain.jsonl`, one line per `Commit` with the full key slice; `rebuildChains()` replays it
  at `Load()` today only to rebuild `prefixes`, and discards the keys.
- The eviction loop today is one `byAge()` sorted pass inside `Prune()` and `Reserve(need)`.
  `Reserve` is called before every save (`cache.save` → `files.Reserve`); `Prune` runs every
  10 minutes from `main.go` and once at startup inside `Load()`.
- `Stats()`/`total()` read `all()` — both indexes, counted once — and must keep equaling the
  folder.
- **Prerequisite**: `chain-wide-save-gating` (planned, implement after) makes `s.entries` and
  `s.prefixes` strictly disjoint at runtime and after `Load()`. Role classification, ancestor
  lookup, and the tests assume that disjoint baseline; `entryKind` is unambiguous only on it.

## Goals / Non-Goals

**Goals:**
- Rank by `ΔT/GiB × role weight × exponential decay`; lowest score evicted first, recomputed
  after every single eviction (iterative), producing geometric thinning.
- Chains in memory at runtime and after restart, rebuilt from data the store already writes.
- Short prefix TTL, long tip/root TTL, tunable half-life; all defaults preserve today's
  aggressive turnover on the measured workload.
- Eviction quality readable in Prometheus and structured logs.

**Non-Goals (design-level, beyond the proposal's):**
- No static per-namespace floors, per-model directories, per-chain quotas — scoring makes
  27B reviewers survive young and lose old on its own; a floor reserves dead quota.
- No delta snapshots, compression, chunking, or engine changes; store-side only.
- No `os.Stat` in the eviction hot path; victim selection is pure map lookups.
- No change to save gating, restore logic, `Lookup`, `Covered`, `Touch`, `Forget`, `Adopt`
  semantics beyond carrying `Chain` along.

## Decisions

### D1: Chains live on `Entry`, from data already on disk
Add `Chain []string` to `store.Entry`. `Commit()` stores a defensive copy of `keys` (the
caller's slice is the cache's live `live` slice and is mutated later). `rebuildChains()`
restores `e.Chain = l.Keys` for each surviving line. Fallback: a surviving prefix entry `pe`
with `len(pe.Chain) == 0` that appears at index `idx` in a surviving descendant line `l`
gets `pe.Chain = copy(l.Keys[:idx+1])`. Chain restoration and the descendant fallback run
**after** the prerequisite's two-phase promotion in `rebuildChains()` — against the final
disjoint index, so "prefix entry" is unambiguous. `Adopt()` needs no chain rewrite — `Chain`
holds raw message hashes, no `ns/fp` prefix, so adoption re-keys map slots only.

- *Alternative: keep chains only in the cache (`Mark`/active-set as `docs/disk-cache-brief.md`
  §10.1 proposed).* Rejected: the store already receives `keys` in `Commit` and already
  persists them in `chain.jsonl`; discarding them after `rebuildChains` is the information
  loss, and a store-side copy survives restarts without cache cooperation. Cost:
  ~100–300 files × ~200 hashes × 64 B ≈ 1–4 MB RAM, negligible.

### D2: `entryKind(e)` — role by identity, token-aware root test
(mu held) `"root"` if `len(e.Chain) > 0 && len(e.Chain) <= 2 && e.Tokens < RootMaxTokens`,
checked **first** so a root that lives in `prefixes` after conversations grew past it is still
`root`; `"last_key"` if `s.entries[ns+"/"+fp+"/"+e.Key] == e`; `"prefix_alias"` otherwise.
`RootMaxTokens` is a new `store.Options` field wired from `cfg.MinTokens` in `main.go`.
Rationale: the cache's short rule admits a save when `ownTokens ≥ MinTokens` at ANY chain
depth, so `len(Chain) ≤ 2` is necessary for a root but NOT sufficient — a 2-key file saved at
`≥ MinTokens` (e.g. a 20k turn-2 boundary) is an ordinary fork point, and weight 10.0 would
over-protect it by 10× (a 20k/1.5 GiB turn-2 boundary scores ≈111k as root vs ≈11k as
`prefix_alias`). The root-floor admission (`len(live) ≤ 2 && MinTokens/4 ≤ ownTokens <
MinTokens`) is exactly `≤ 2 keys && tokens < MinTokens`. On the disjoint baseline of the
prerequisite change, an entry is in exactly one index, so the checks cannot conflict.
- *Alternative: `len(e.Chain) == 1` only.* Rejected: it drops the turn-2 shared opening
  (~3,300 tokens, 2 keys) that compaction and same-opening forks restore from, which is the
  highest-hit-rate file in the workload.

### D3: `marginalTokens(e)` — unique tokens lost
(mu held) `len(e.Chain) <= 1` → `max(e.Tokens, 1)` (no ancestor possible, chain unknown,
legacy). Else walk `i = len(e.Chain)-2 … 0`: `aid = ns/fp/Chain[i]`; `anc = s.entries[aid]`
then `s.prefixes[aid]` (the disjoint baseline makes the order immaterial, and the dual lookup
stays correct if an index ever aliases); skip `anc == nil`, `anc == e`, `anc.Tokens > e.Tokens`;
first usable `anc` → `max(e.Tokens - anc.Tokens, 1)`. No surviving ancestor → `max(e.Tokens, 1)`
— deleting a sole checkpoint loses the whole conversation.

- *Alternative: clamp ΔT by `RegrowTokens` gaps.* Rejected: gaps come from real commit
  history; the clamp at 1 is enough to keep degenerate entries minimal and scores finite.

### D4: `evictionScore(e, now)` and the formula
`score = (ΔT / sizeGiB) × w × decay`; `sizeGiB = e.Size / 2^30` clamped to ≥ 1/1024 (1 MiB
floor); `w`: root 10.0, last_key 3.0, prefix_alias 1.0; `age = max(now − e.Used, 0)` (clock
skew); `decay = 2^(−age/EvictHalfLife)`, `EvictHalfLife` default 8 h, `≤ 0` → `decay = 1`.
Lowest score evicted first. Tie-break: equal within `1e-9` → older `Used` first, then
lexicographically smaller `Name()`.

Sanity table (encoded in tests; half-life 8 h):

| file | ΔT | GiB | kind | age | score |
| --- | --- | --- | --- | --- | --- |
| new Strata fork | 4,096 | 1.6 | prefix_alias | 5 m | ~2,530 |
| old sole Strata tip | 100,000 | 1.54 | last_key | 16 h (2 HL) | ~48,700 — 19× safer |
| fresh 27B tip | 100,000 | 12.0 | last_key | 10 m | ~24,750 — 10× safer |
| stale 27B tip | 100,000 | 12.0 | last_key | 24 h (3 HL) | ~3,125 — yields |
| chain root | 3,300 | 0.05 | root | 24 h | ~82,500 — survives |

- *Alternative: rank by `(tokens, age)` tiers (brief §10.1).* Rejected: tiers discard the
  density that makes a root 10× valuable and a fork point near-worthless; the continuous
  formula encodes both in one number.
- *Alternative: weight by bytes-per-token value density per route.* Rejected: ΔT/GiB *is*
  the density — measured 59 s/GiB Strata vs 7 s/GiB 27B falls out of the formula with no
  per-route constants.

### D5: Iterative `pickVictim`, never a pre-sort
(mu held) scan `s.all()`, return the entry with the minimum `(score, Used, Name())`. In the
`Prune` size loop and the `Reserve` size/disk loop: pick one victim, drop it via
`dropWithMeta(v, why, kind, deltaT, score)`, re-evaluate `total`/`free`, repeat. In chain
`K0→K1→K2→K3`, evicting `K1` makes `marginalTokens(K2)` jump from `T(K2)−T(K1)` to
`T(K2)−T(K0)` on the next iteration, so `K2` is spared and the next victim comes from the
next dense gap — geometric thinning emerges without any explicit thinning rule.
Cost: `len(all())` is 50–300; each pick is pure map lookups, < 100 µs. A pre-sort is
*wrong* by construction: marginal values are relative to surviving files, which change on
every eviction. `Prune()` is edited by the size pass first (tasks 2.3), then the age pass is
prepended to it (task 3.1) — the final `Prune` = age pass, then iterative size pass.

### D6: Split TTL in `Prune` — age pass, then size pass
Age pass (deterministic `byAge()` scan): `kind = entryKind(e)`; `ttl = MaxAge`; if
`kind == "prefix_alias" && PrefixMaxAge > 0 && (MaxAge <= 0 || PrefixMaxAge < MaxAge)` then
`ttl = PrefixMaxAge`; `ttl > 0 && now−Used > ttl` → compute ΔT for logging, subtract size,
drop with reason `age`. Size pass: `while total > MaxBytes: pickVictim, drop reason "size"`.
`Reserve` keeps its pre-check (`need > MaxBytes` or floor unreachable → `false`, evict
nothing) and its `disk`-vs-`size` reason split, and uses `pickVictim` for both.

### D7: One event hook, `OnEvict(EvictEvent)`
Replace `OnEvict func(reason, bytes)` with `OnEvict func(EvictEvent{Reason, Kind, Bytes,
MarginalTokens, TotalTokens, Namespace})`. Grounded caller check: `cmd/vram-mux/main.go`
(`OnEvict: m.Evicted`) is the only external caller, `proxy.Metrics.Evicted` its sink, so a
single clean signature change covers everything; keeping `OnEvict` alongside an
`OnEvictEvent` doubles the seam for one caller. Load-time `remove()` calls (unreadable,
duplicate, stale temporary) fire events with zero `Kind`/`MarginalTokens` — the metric and
log fields tolerate it. `drop` gains `dropWithMeta` (kind/ΔT/score fields); plain
`drop(e, why)` stays for non-score reasons.

### D8: `chain.jsonl` compaction inside `Prune`
`chain.jsonl` grows ~400 KB per 800 commits (deep chains × 64-byte hashes: 740 commits at
median depth 107, up to 407, ≈ 19 MB), and `appendChain` rewrites the whole file per commit.
Track `s.droppedSinceCompact` (increments in `drop`/`remove` when the dropped entry's
namespace/fingerprint/key matches a chain line at commit time — approximate: increment on
every tracked drop, compact when ≥ 100); `compactChains()` (mu held, inside `Prune`)
rewrites the file keeping only lines whose file is still tracked, through the existing
`.chain.jsonl.tmp` atomic rename. Same replay semantics as `rebuildChains`' startup cleanup,
so `Load()` behavior is unchanged.

### D9: Flags and defaults
`--prefix-retention-hours` (`PREFIX_RETENTION_HOURS`, default 48, `0` = split off),
`--evict-half-life-hours` (`EVICT_HALF_LIFE_HOURS`, default 8, `0` = no decay), added to
`config` in `cmd/vram-mux/main.go`, validated positive-or-zero, wired into
`store.Options{PrefixMaxAge, EvictHalfLife, RootMaxTokens}`; `RootMaxTokens` is not a flag —
it is wired from `cfg.MinTokens` so the root role matches the cache's admission boundary
exactly. `--max-gib` and `--retention-days` keep their defaults (80 is the live value, 7 the
default). Kong env naming follows the existing flags.

### D10: Tests ride the existing seams
`Options.Now` and `Options.FreeSpace` are already injectable; new tests drive them
(`Now()` advancing 16 h/24 h) with `MaxBytes` set so `Reserve`/`Prune` fire. Required suites
(`internal/store/store_test.go`): `TestMarginalEvictionProtectsOldLastKeyOverNewPrefixes`,
`TestMarginalEvictionGeometricThinning` (K0..K5 step 4k),
`TestMarginalEviction27BReviewerLifecycle` (fresh 12 GiB tip survives, 24 h stale tip loses
to Strata `last_key`), `TestMarginalEvictionProtectsChainRoot` (with the D2 negative case: a
2-key, `≥ RootMaxTokens` boundary in `prefixes` is `prefix_alias` at weight 1.0, asserted
alongside the 3.3k-token root), `TestSplitTTL`, `TestMarginalEvictionSurvivesRestart` (Commit
→ reload → same kinds, ΔT, victim order). Metric test in `internal/proxy` verifies
`vram_mux_evicted_marginal_tokens_total{reason,kind}` increments. `make test` (gofmt, vet,
`go test -race`) and `make lint` must pass.

## Risks / Trade-offs

- [Score thrash: a hot tip toggling roles as chains thin] → iterative re-evaluation is the
  intended behavior; `Touch` on restore keeps tips hot, and tie-break is deterministic, so
  thrash stays bounded by the half-life window.
- [Root weight 10 is a guess] → `ΔT/sizeGiB` for roots is already ~66,000/GiB measured; the
  weight mostly protects tiny roots against decay. If roots prove over-protected, lower to
  3–5 via one-line change; the sanity table test will flag the shift.
- [Chains for very wide forks] → 407 keys × 64 B per entry, worst ~26 KB; 300 entries ⇒
  ~8 MB worst-case RAM. Acceptable; no on-disk change (`chain.jsonl` already stores it).
- [Compaction counter is approximate] → drops of untracked/unrelated files inflate
  `droppedSinceCompact` slightly; compaction is idempotent (keeps exactly surviving lines),
  so over-triggering costs one rewrite, never correctness.
- [`appendChain` remains O(file) per commit] → compaction bounds the file at live-line size;
  a write-on-per-commit delta format is explicitly out of scope (engine support needed).
- [Restart ordering] → `Touch` writes mtime, `Load` reads mtime, so `Used` survives restarts
  through the filesystem clock; scoring is on `Options.Now`, so tests are clock-stable.
- [O(n) scan per eviction] → 300 files × 300 evictions worst case per prune pass =
  ~90,000 map lookups, sub-millisecond; fine at 10-minute cadence.

## Migration Plan

Land after `chain-wide-save-gating` is merged. Deploy with defaults (`48 h` / `8 h`);
rollback knob — partial, not a full revert: `--evict-half-life-hours=0
--prefix-retention-hours=0` disables decay and the split TTL, leaving flat-weight
`ΔT/GiB × w` scoring; it does not revert to LRU and does not undo the role weights. A true
rollback is a code revert of the change. Verify on the live box with
`vram_mux_evicted_marginal_tokens_total{reason,kind}` before and after: expected effect is
zero `age` evictions for tips/roots before 7 d, prefix aliases aging out at 48 h, and size
evictions choosing the low-density fork points first.

## Open Questions

- The exact half-life (8 h is a first estimate anchored to the measured 47-minute
  turnover: a 47-min-old file is already cold); tune from
  `evicted_marginal_tokens_total` trends after deployment — no spec change.
- Prefix TTL 48 vs 24 h: 48 chosen to cover a workday of subagent forks; 24 is a flag-only
  experiment.
