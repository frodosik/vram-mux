# Changelog

## Unreleased

### Added

- Optional `--tool-grace` waits briefly between competing Chat Completions tool loops when the resident
  has already returned quickly from a tool. The default is off.

- Optional `--resident-grace` (`RESIDENT_GRACE`, default `0s`) keeps a model available across short tool calls.
  A competing route skips the wait at the resident streak cap.

### Fixed

- Startup warnings for unknown flags omit their values, including inline credentials.

- A route change now waits for all multiplexed resident requests to finish before saving or unloading the model.

## 0.3.2 (2026-12-21)

### Fixed

- **A loaded engine whose arbiter thought the card was idle is reconciled instead of denied.**
  After a swap failed on a cancelled client (llama.cpp kept loading the child), or after a proxy-only
  restart, `resident` was empty while the engine held a model; every request then waited on the
  free-VRAM gate for the model it was itself trying to load and was denied. `swap` now adopts a
  target that is already loaded (or sleeping), finds another loaded route to unload before gating,
  and runs the card transition under a context detached from the client cancel so a load the engine
  will finish cannot become ownerless. Regression: `TestSwapAdoptsLoadedTargetWhenCardIsIdle`,
  `TestSwapReconcilesHiddenLoadedRoute`, `TestSwapFinishesLoadAfterClientCancel`.

## 0.3.1 (2026-12-21)

### Fixed

- **The resident streak cap no longer wedges a one-route workload.** After `--max-resident-streak`
  admissions the picker preferred another route and, finding none queued, returned no waiter at all;
  every later request for the resident route parked in `cond.Wait` until an arbiter restart. If no
  other route is waiting, the resident route is picked again past the cap; another route still gets
  priority whenever it is queued. Regression:
  `TestStreakCapDoesNotStallTheResidentWhenNoOtherRouteWaits`.

## 0.3.0 (2026-12-20)

### Added

- **Chain-wide save gating**: before a save the store checks the whole key chain, not only the last key. A checkpoint
  indexed for any ancestor key — no deeper than the conversation, on disk at its indexed size, within the trigger's
  gap — makes the save a `covered_chain` skip: writing 1.6 GB and 1.37 s to dodge ~0.5 s of prefill was the measured
  waste (795 saves, 1.276 TB, 47-min turnover). The gap is `max(--regrow-tokens, tokens × --save-min-gap-pct / 100)`
  for switch and idle, `--yield-regrow-tokens` for a yield, which always loses the live slot. The root turn
  (`--min-tokens/4`) and the compaction root still save; growth at exactly the gap saves.
- New flags `--save-min-gap-pct` (`SAVE_MIN_GAP_PCT`, default 3) and `--yield-regrow-tokens` (`YIELD_REGROW_TOKENS`,
  default 1024); negatives are refused at startup. The rollback knob is `--regrow-tokens 0 --save-min-gap-pct 0`
  (chain gate off, exact-key gate tightens to exact match), `--yield-regrow-tokens 0` restores today's yield gate.
- **Eviction by marginal value**: files go by value, not age. `score = (ΔT / sizeGiB) × role weight × decay` —
  ΔT is the unique tokens a file adds over its nearest surviving chain ancestor, role weight 10 for the conversation
  root, 3 for a tip, 1 for a turn-boundary prefix alias, decay `2^(−age / --evict-half-life-hours)`. The victim is
  re-evaluated after every drop, so thinning a chain doubles its descendants' ΔT: the shared opening and the newest
  fat tip survive longest, and 2 GiB of 100K-token forks yields to a 1.6 GiB fork point.
- **Chain tracking**: `Commit` stores a defensive copy of the conversation's keys on the entry, `Load()` replays
  `chain.jsonl` to restore each surviving line's chain (plus a descendant fallback for prefix entries whose own line
  was dropped), and `Prune` compacts `chain.jsonl` once ≥ 100 tracked files have dropped.
- **Split TTL**: the age pass runs first in `Prune()` — a turn-boundary prefix alias expires at
  `--prefix-retention-hours` (48 h default, `0` = keep `--retention-days`), roots and tips keep `--retention-days`;
  the size pass follows and evicts by score.
- New flags `--prefix-retention-hours` (`PREFIX_RETENTION_HOURS`, default 48) and `--evict-half-life-hours`
  (`EVICT_HALF_LIFE_HOURS`, default 8); negatives are refused at startup.
- New metric `vram_mux_evicted_marginal_tokens_total{reason,kind}` (`kind` = `root`, `last_key`, `prefix_alias`,
  `none` for non-score deletions); the `evict` log line carries `kind`, total `tokens`, `marginal_tokens` and the
  `score` that ranked score evictions.
- **The project is `vram-mux`** (module `github.com/frodosik/vram-mux`, command and binary `vram-mux`,
  `go install github.com/frodosik/vram-mux/cmd/vram-mux@latest`): the same proxy, named for what it does — multiplexing
  one GPU across engine processes. Flags, env vars, the session-file names `dc-*.session` and the keying salt are
  unchanged, so an existing session folder and an existing command line work with only the binary name to change.
- Install path: `go install github.com/frodosik/gpu-arbiter/cmd/gpu-arbiter@latest`.
- **The project is `gpu-arbiter`** (module `github.com/frodosik/gpu-arbiter`): one GPU shared by
  several engine processes, with the arbiter owning model loads, the drain queue, and the free-VRAM
  gate. The metrics namespace is `gpu_arbiter_*`.
- A **nvidia-smi fallback** for the free-VRAM gate: the amdgpu sysfs node is preferred, a box with
  no amdgpu card gets `nvidia-smi --query-gpu=index,memory.free,memory.total` with a 2 s timeout;
  `--gpu-index` pins a card, `-1` (default) picks the card with the most VRAM.
- `--strata-model` is **required when a Strata route is used**; the Strata route is built only when
  the model is named, so a box with `--route` flags only needs no Strata. A config with no model and
  no route is refused.
- **Turn-boundary files below `--min-tokens`**: the first turn of a conversation (1–2 chain keys) is
  admitted at `--min-tokens/4`, so a fresh spawn can be restored from disk. A small file never
  teaches the route's bytes-per-token.
- **A prefix-restore index**: a chain key from an earlier turn resolves only to a file saved when
  that key was terminal, bounded by the prompt estimate, so a fork behind a grown parent restores
  the parent's boundary file, never the grown file.

### Changed

- **Eviction ranks by marginal value**: `Prune`'s size pass replaces pure LRU with the score ranking above; the
  oldest file is used only as the tie-break, so a stale prefix alias yields to a fresh tip.
- **`vram_mux_re_prefill_tokens_total` counts the prompt estimate of a miss** (`len(body) / --body-divisor`), not the
  number of chain keys: on `no_copy` and `restore_failed` it adds the tokens the engine re-reads, and 0 with
  `--body-divisor 0`. Dashboards reading the old series see the corrected, larger numbers.
- A skipped save logs `trigger` and `gap` next to `reason`, and `vram_mux_saves_skipped_total` gains the
  `covered_chain` reason.
- **The Prometheus namespace is `vram_mux_*`** — `vram_mux_files`, `vram_mux_bytes`, `vram_mux_max_bytes`,
  `vram_mux_requests_total{action}`, `vram_mux_saves_total`, `vram_mux_restores_total`,
  `vram_mux_swaps_total`, `vram_mux_resident_info{route,model}`, `vram_mux_queue_length` and the rest replace the
  `gpu_arbiter_*` series. Dashboards, recording rules and alerts naming the old series must be renamed. The `/requests`
  action field stays `diskcache` — it names the cache component, not the project, and consumers of that JSON keep working.
- `--log-file` defaults to `/var/log/vram-mux/vram-mux.log`; the example systemd unit is `vram-mux.service`, and the
  paths in `contrib/` and `examples/` are `/var/lib/vram-mux/sessions` and `/etc/vram-mux/api.keys`.
- **The chain-key salt stays `"strata-diskcache v1\0"`,** the upstream's name. It is the chain root every saved file's
  keys derive from, so a rename would invalidate every `.session` file on disk; the comment in `internal/proxy/key.go`
  says so. `github.com/tfyl/strata-diskcache` stays credited at fork point `709faf6`.
- `Covered` ("already on disk") consults **only the last chain key** of the request, never ancestor
  keys: a new conversation that shares a system prompt with an older one is no longer treated as
  cached, and its turn-boundary file is written.
- A save's size is read from **the engine's own count** (`cache + prompt + predicted` for the
  conversation it just served), not the count the route stored for the conversation served before:
  a stale big count used to skip a small conversation's boundary save, and a stale count admitted
  tiny conversations as multi-hundred-MB prefix files.


- The arbiter owns model loads: admission loads the resident route's model when the engine reports
  unloaded, and a load that succeeds drops that route's live-conversation beliefs. The cache no
  longer wakes an engine by sending a request. A load the engine refuses is fail-open.
- The VRAM gate asks for a route's floor, not what it fills, and auto-detects the card with the
  most VRAM when `--vram-sysfs` is left at its default.
- A save's bytes-per-token estimate is learned only from a save of at least `--min-tokens`, and is
  clamped to 4 KB..256 KB/token, so a short conversation's file does not poison the next reserve.
- The instance port is not part of a llama fingerprint, so slot files survive a router restart.
- `reloads_total{route}` is exported, and `swap_blocked_total` reports `reason="reload"` for a
  reload that the gate refused.
- **A request must name a served model** when the routes were configured with `--route` flags: a
  model the arbiter does not serve, or no model at all, is answered 404, not by the route that
  happens to hold the card. In single-route mode the resident answers, and the request line and
  `/requests` carry the model that was asked for next to the route that answered.
- `--max-idle-save-tokens` (default 32768) skips a background idle save of a longer conversation,
  and an idle save is skipped while a request is queued for the card: the 1.4 GB a 100K-token
  session writes takes ~110 s behind the save lock, and the yield save at the switch writes the
  same file in ~4 s.
- `strata_diskcache_resident_info{route,model}` shows which model owns the card: every route's series is
  written at startup, 1 for the route the arbiter says owns the card and 0 for the rest, so the first scrape
  answers the question the gauge exists for.
- A generation body over `--max-body-mib` is admitted through the same `Acquire` as any request: the model in
  its prefix is made the resident before the bytes reach a server, so an oversized request never runs on a route
  whose model is not loaded. The model is read from the prefix (a truncated body keeps it), and a refusal is
  recorded in `/requests` and in `requests_total{action="refused"}`.
- An oversized generation body is registered as engine-touching at admission (`inflight`/`seq`), the bookkeeping a
  keyed request pays: the idle save of the turn before it finds the card busy and steps out, instead of writing
  behind the request and holding the save lock for its length.
### Fixed

- **A sleeping llama.cpp model no longer wedges admission (issue #1).** The router reports a preset whose
  `--sleep-idle-seconds` released the weights and context as `sleeping`; the arbiter treated that as unloaded, posted
  `/models/load` (400 `model is already running`) and then polled for `loaded` for the whole load timeout while the
  request that would wake the model waited behind the admission. `sleeping` now counts as resident (the forwarded
  request wakes the child), `Load` accepts it as a successful resident state, the cache drops the lost live
  conversation, and a slot call answered 503 `not loaded` is recognised as unloaded so the wake-and-restore path can
  run. Regression: `TestLlamaSleepingIsResidentAndLoadReturns`, `TestSleepingModelIsWokenByForwardedRequest`.
- **A load refused by an engine that was not answering is no longer a false "GPU busy".** A swap unloaded the old
  model, then `POST /models/load` failed with `dial tcp ...: connect: connection refused`; the arbiter kept the old
  route as resident and the proxy answered 503 "the GPU is busy: ..." while the card was free. The arbiter now records
  the card as idle after a successful unload, retries a transient engine-unreachable load for `--load-retry-s`
  (200 s default), and reports a typed load failure whose 503 names the engine and the real cause. `resident_info`
  clears every route when the card goes idle, so a reader (including the old wake-guard mitigation that raced a swap
  and could load a second model) never sees a stale owner. Regression:
  `TestTransientLoadFailureIsRetried`, `TestTransientLoadFailureExhausts`, `TestLoadRefusalLeavesCardIdle`,
  `TestLoadFailureIsNotReportedAsGpuBusy`, `TestQueueIdleClearsResidentInfo`.
- **A picked waiter whose client walks away no longer wedges the queue.** If another
  waiter's `pick` marked it chosen (and the card busy) just before the client's context
  was canceled, the cancel branch removed the waiter but left `busy` set; every later
  request parked forever. It now clears the chosen/busy state and broadcasts. A load
  retry that is interrupted returns the caller's `context.Canceled`/`DeadlineExceeded`,
  not the last connection error. A sleeping llama route is skipped by `SaveLive` too, so
  a swap away from it never wakes it for a slot save just before the unload. Regression:
  `TestCanceledChosenWaiterReleasesTheCard`, `TestLoadRetryHonorsCancellation`,
  `TestSleepingModelIsNotSavedOnSwap`.
- **`Load()` keeps entries and prefixes disjoint**: the chain replay promotes an ancestor's entry to a prefix alias and
  clears its last-key slot after the whole replay, so `Stats()`, the prompt-bound descent and the restart behave the
  same before and after restart; a chain line naming a removed duplicate drops, its alias points at the surviving
  entry, and a `Namespace: ""` line aliases only the legacy index until `Adopt` re-keys it.

- **Every file the store tracks is unlinked when it leaves the index.** A conversation saved again past
  `--regrow-tokens` is keyed by the same last chain key with a longer token count, so `Commit` replaced the entry
  for that key and left the older `dc-<ns>-<fp>-<key>-<oldTokens>.session` on disk with nothing counting it: the
  production leak, 530 orphan files, one per repeated save of a growing conversation. The superseded file goes, as
  does a file a rename lands on, a legacy file `Adopt` overwrites, an entry `drop` evicts from a key it no longer
  owns, and the leftover of a rename that failed.
- **The turn-boundary files the prefix index holds are under the cap.** The size cap, the LRU, the age limit, the
  free-space floor and `Stats` read only `entries`, so a file moved into the prefix index at a turn boundary left
  the accounting and the folder grew without bound. The cap, the gauges and the disk are now one set: the store
  counts every file it owns, deduped. Production shape: 569 files and 712 GiB on disk against
  `gpu_arbiter_files = 39` and `gpu_arbiter_bytes = 78.09 GB` under an 85.9 GB cap.
- **`gpu_arbiter_files` / `gpu_arbiter_bytes` are the folder**: `Stats` reports the files the store owns, so a
  scrape that says the cap is not reached says the folder is not reached. `Load()` prunes the whole folder, counted
  this way, under `--max-gib` at startup, and keeps the longest file of a key that has several.

### Added

- `internal/store` asserts the invariant in tests: `assertDiskMatchesStats` sums the folder's `dc-*.session`
  files and their bytes and requires the count, the bytes, and the cap to match the index after every save, so a
  file the index dropped without unlinking it fails at the save that made it. The suite runs 50 growth saves
  (10k → 155k tokens, 20x the cap), 100 saves through `cache.save` under a cap the saves overshoot 5x over,
  restarts, prefix-index rebuilds, `Adopt` collisions, and parallel saves under `-race`.
- **A control POST is checked against the resident too**: in strict mode a POST outside the three generation
  paths is read for a model name (a 64 KiB prefix) before a byte reaches an engine, and a POST naming a model that
  is not the resident's, or that no route serves, is answered 404 with no engine touched; the rest of the body is
  forwarded whole. A POST that names no model (`/slots`, `/v1/unload`, a raw prompt) goes to the resident, as
  before, and in single-route mode no control body is read at all.
- A 503 for a card that was busy for a served model is recorded in `/requests` and counted as
  `requests_total{action="denied"}`, so a denial is read next to the 404 refusals, not only in the log. A request
  whose client walked away while it waited for the card is not counted: no record, no counter, no 503 body.

- **Flags take two dashes** (`--session-dir`, not `-session-dir`). The environment variables are unchanged.
- `go install` path is now `github.com/tfyl/strata-diskcache/cmd/strata-diskcache@latest`.
- Session files are named `dc-<fingerprint>-<key>-<tokens>.session`. Files in the first version's format are
  deleted at start.
- `strata_diskcache_save_seconds` and `strata_diskcache_restore_seconds` are histograms now (`_sum` as before, plus
  `_count` and buckets). Go runtime and process metrics are exported too.
- Restructured into `cmd/` and three `internal/` packages, with slog, Prometheus client_golang, kong, errgroup and
  lumberjack in place of hand-rolled code.

### Added

- Logging to stderr, a file, or both; text or JSON; a level. Log files rotate by size, are gzipped and pruned by
  count and age (`--log-*`). One `request` line per generation request, with no message content.
- Files are tied to Strata's model, version, context, KV type and control vector, and deleted when those change.
- Strata restarts and unloaded engines are noticed (from `/v1/status`), and so are 5xx answers: the proxy stops
  assuming anything is in RAM.
- `--max-body-mib`: larger bodies are streamed through without buffering.
- `--shutdown-s`: on SIGTERM, running requests and a save under way get this long to finish.
- Any non-GET request outside the three generation endpoints makes the proxy forget the live conversation.
- `/health` on the admin listener; golangci-lint in CI; `docs/design.md` with the edge cases and their tests.

### Fixed

- `/metrics` of an unloaded engine no longer reads as a fingerprint, so an unload no longer evicted the session
  files of the engine that was loaded.
- An engine unloaded by `--lazy` / `idle_unload_s` wakes for a restore: the proxy sends a 1-token request, checks
  that the engine is still the one the file was written for, and retries the restore the engine refused. A failed
  wakeup, or a woken engine with another fingerprint, is reported as what it is.
- A client that closes the connection after the stream's terminal event counts as a complete answer: the
  conversation stays live and is saved. The marker is looked for in the whole chunk, because Responses writes
  kilobytes after `response.completed`, and `[DONE]` is anchored to its line, so the model quoting it in the
  answer is not the end of the stream.
- A session file that restores less than half the tokens its name claims is forgotten, so the conversation is
  saved afresh instead of being skipped as already on disk.

## 0.1.0 (unreleased)

- First version: pass-through proxy for Strata with an on-disk conversation cache. Saves while idle or when a
  switch would lose a conversation, restores from disk when it is no longer in RAM, and enforces an age limit, a
  size cap and a free-space floor. Prometheus metrics and a `/requests` log. Tested with Strata v0.1.45.
