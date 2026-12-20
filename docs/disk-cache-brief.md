# Disk KV-cache: how it works, saves, deletes — a brief for discussion

Evidence: the running box, 2026-11-22. Code: `github.com/frodosik/vram-mux`
(this repo), engine `Strata 0.1.61`, client `deepseek-harness` (DSH). Every
number below is measured on this box, not estimated.

## 1. Topology

One GPU card (24 GiB, card1), three routes, one route resident at a time:

| Route | Model name | Backend | Context | KV format |
| --- | --- | --- | --- | --- |
| `strata/qwen3.8-flash-next-iq2_xs` | `qwen3.8-flash-next-iq2_xs` | Strata :8095 | 196,608 | k8v4 |
| `llama/Swift-27B` | `qwen3.8-swift-1.5-architect` | llama.cpp router :8001 | 196,608 | q8_0/q8_0 |
| `llama/OrcaCyber` | `orcacyber-security-reviewer` | llama.cpp router :8001 | 163,840 | q8_0/q8_0 + DFlash2 |

`vram-mux` is a reverse proxy on `:8081` that owns the card (arbiter), the
session folder, and the disk-cache decisions. Metrics on `:18082`
(`/metrics`, `/requests`). The client is DSH: one long parent conversation,
subagents launched as separate conversations that share the parent's prefix,
periodic compaction.

Live flags: `--max-gib=80 --min-tokens=4096 --regrow-tokens=4096
--min-free-mib=512 --idle-save-s=2 --max-idle-save-tokens=32768
--body-divisor=4`; retention default 7 days (not overridden). Engine:
`--prompt-cache 2 --prompt-cache-spread --conversation-cache-mib 0
--kv-resident 16384 --session-save-reclaim --kv k8v4`.

## 2. What a session file is

A file is a full snapshot of the engine's live slot KV, named

```
dc-<namespace>-<fingerprint>-<key>-<tokens>.session
```

* `namespace` = sha256(backend + "/" + model), 12 hex. One folder, one
  namespace per route. A file is only ever evicted by the fingerprint of its
  own namespace, so one model's fingerprint learning never deletes another's
  sessions.
* `fingerprint` = the engine identity (version, model files sampled, KV format,
  `--max-context`, MTP window, the switches that change what the cells mean).
  The engine **refuses** a file of another fingerprint.
* `key` = the hash of the request's **last message** — the chain key of the turn
  the file was written at.
* `tokens` = the live token count the engine had for that conversation when the
  file was written. **The engine reuses a restore only when live ≤ prompt**, so
  `tokens` is what makes a file usable for a given request.

Keys are a hash chain, not a file name: a header link (dialect, path, system
prompt, tools, `reasoning_effort`, `thinking`, template kwargs) + one link per
message. A later turn repeats earlier messages, so its keys start with the
earlier turn's keys, and the earlier request's last key names the state its turn
left in the engine. Keys are guesses: Strata matches prompts by tokens itself,
so a wrong guess costs speed, never a wrong answer.

The index is two-level:

* `entries[ns/fp/key]` — the newest file saved for that key (the conversation's
  last checkpoint).
* `prefixes[ns/fp/key]` — for every chain key of an earlier turn, the file that
  was saved when that key was terminal: a **turn boundary**, a **fork point**.
* `chain.jsonl` — one line per commit (namespace, fingerprint, key, tokens, the
  full key chain), replayed at startup to rebuild the prefix index.

`Lookup(prompt keys, promptTokens)` descends the request's keys from last to
first and returns the first file whose `tokens ≤ promptTokens`. A deeper file
cannot serve a shorter prompt, so a checkpoint of turn 110 is never restored for
a request at turn 90.

The invariant: the index owns every file in the folder that is ours, every
file it owns is counted, `Stats` equals the folder, and a prefix alias never
points at a deleted file.

## 3. Saving

Only the **live** conversation can be saved (a parked conversation is out of
reach); the engine writes under a temporary name and renames into place, so a
file under its final name is complete. Saves run between requests, never
interleaved with a generation.

`cache.save` fires for a request that was keyed and ran solo, under the
following gates:

1. **short** — fewer than `MinTokens` (4,096), and the conversation's first
   token is below the root floor `MinTokens/4`.
2. **on_disk** — `Covered(ns, fp, keys, tokens − RegrowTokens)` is true: the
   conversation's **own last key** already has a file within `RegrowTokens`
   (4,096) tokens. `Covered` consults only the last key, by design: a
   conversation that shares only an ancestor key with a deep old session is not
   covered by it.
3. **idle_too_long** — the background idle save is skipped above
   `MaxIdleSaveTokens` (32,768): a 100k session writes 1.4 GB in ~110 s and
   holds the save lock, so a queued request waits.
4. **queue_busy** — other requests in flight.
5. Triggers: **switch** (the outgoing conversation is about to be lost: a
   restore is about to drop it, or the engine would refuse to park it),
   **yield** (the card is being handed to another route), **idle** (2 s of quiet
   after a turn).

**Density measured:** a new turn always has a new last key, so gate 2 almost
never fires, and every switch writes a full snapshot. Over 11.94 h of uptime:
795 saves = 1.276 TB written, 1.6 GB per save, 1.37 s per save, 663 switch +
132 yield. Writes ≈ 107 GB/hour.

`Commit` then moves the superseded last-key entry of each ancestor key into the
prefix index, so the turn-boundary file survives every later commit.

## 4. Restoring

On a switch, the incoming conversation's file is restored unless the
conversation is believed parked in RAM. `Touch` refreshes the file's mtime on a
hit, so a hot checkpoint stays hot. Measured: 736 restores, 1.155 TB read in
779 s (1.48 GB/s), 1.57 GB and ~104k tokens per restore, 0.7–1.5 s per restore.

At the route level over 11.94 h: 745 requests `continue` (a turn that
continues the live conversation, no cache work), 736 `disk`, 67 `miss`.

The value: a restore of 104k tokens replaces a fresh read at ~1,200 tok/s, so
≈ 87 s of GPU prefill per restore → **~17.8 hours of prefill avoided in 11.9
hours of uptime**, for 779 s of restore time.

The restored files in a 14-minute sample were 7 distinct mid-chain checkpoints
(72,670 / 75,018 / 102,279 / 102,661 / 103,983 / 118,220 / 118,917 tokens) —
never the newest file of a conversation. Prefix checkpoints are the value.

## 5. Deleting

Seven rules. Six of them use one criterion: **mtime = last use** (a save or a
restore), sorted by `byAge()` (LRU-oldest first):

| Rule | Where | Trigger | `reason` in the log |
| --- | --- | --- | --- |
| stale temporaries (>1 h) | `Load` | startup | `stale_temporary` |
| unparseable name / empty file / old format | `Load` | startup | `unreadable` |
| two files of one key | `Load` | startup, keep the longer | `duplicate` |
| age limit (7 days default) | `Prune`, every 10 min | `now − Used > MaxAge` | `age` |
| size cap (80 GiB) | `Prune` every 10 min + `Reserve` before every save | `total > MaxBytes` | `size` (or `disk` for the free-space floor) |
| superseded last key | `Commit` | regrowth save | `superseded` |
| fingerprint change | `KeepFingerprint` | engine identity changes | `fingerprint` |
| restore refused / file truncated | `Forget` from the cache | on failure | `restore_failed`, `truncated` |

Measured over 11.94 h: **755 evictions, 1.278 TB deleted, 100% `reason=size`.
Zero `age` evictions.** The store never holds a file 7 days: writes are 107 GB/h
against an 83 GB store, so the folder's whole content turns over in ~47 minutes.
The age limit is dead code in practice — a session idle 25 minutes loses
everything, and a session idle 2 days was long ago evicted by size.

Right now the folder is 60 files, 82.9 GB — **all in one namespace**:

* 9 last-key files = 13.8 GB;
* 51 prefix aliases = 69.1 GB;
* the two llama namespaces hold **0 bytes**: every 27B launch is a cold
  re-prefill (168k tokens ≈ 126 s; measured 15 s for a short 27B launch).

The global cap + age-LRU gives the disk to the route that writes most often.

## 6. How the context sits in the models

| | Strata flash-next | Swift-27B |
| --- | --- | --- |
| KV bytes per token (measured, file size) | 15.0 KiB/token (k8v4) | ~120 KiB/token (q8_0 K + q8_0 V + MTP) |
| File for a 100k conversation | 1.54 GB | 12 GB |
| Prefill rate | 1,150–1,330 tok/s | ~1,150–1,330 tok/s |
| Prefill saved per restore | ~87 s | ~50 s (for 60k tokens) |
| **Prefill seconds per GB of disk** | **~59 s/GB** | **~7 s/GB** |

So a Strata checkpoint is ~8× more valuable per GB than a 27B checkpoint, and
the current LRU evicts the 27B files first — by age, not by value density,
which happens to be the right order today.

RAM tiers the engine has (all off on this box, and the live config matters):

* `--prompt-cache N` — turn checkpoints in host RAM, up to 6, ~118 MB each,
  taken at the start of each new assistant turn and every 16k prompt tokens.
  Live: **2**, with `--prompt-cache-spread` on, which thins the kept points
  geometrically back from the end — the engine already implements
  "checkpoint density ∝ recency" in RAM.
* `STRATA_CKPT_VRAM_SLOTS=N` — the last N checkpoint states stay in VRAM
  (118 MB each), restore 28–47 ms.
* `--conversation-cache-mib` — the RAM parking of whole conversations. Live:
  **0**, so parking is off: the proxy's log shows 0 `ram` actions, 736 `disk`.
  A parked 100k conversation costs ~1.38 GB host RAM; `--session-save-reclaim`
  is on, so a save that fails its RAM check releases parked and unpinned
  checkpoints first.

A snapshot ("session file") holds running state, checkpoints, used K/V pages
and draft-layer K/V: it is the engine's state, not a chat export; the client
still sends its messages, and the restore matches by tokens.

## 7. Workload shape, which decides everything

The store's content is dominated by **one chain**: 740 commits, chain depth up
to 407 turns, surviving files at median depth 107.

* A subagent launch sends the parent's messages + a launch turn: its keys
  include the parent's chain keys, and `Lookup` finds the parent's file for the
  key at the launch turn. A child forks at the parent's **current** turn, so
  fork points are consumed in a narrow window just behind the current end.
* A subagent that finishes never comes back; its checkpoints are dead.
* A compaction replaces the message list, so the compacted session shares only
  the header key: it restores from the **chain root** file (the shared opening,
  ~3,300 tokens, kept by the root floor `MinTokens/4`) and reads the rest fresh.
  Chain roots are the cheapest, highest-hit-rate files.
* Adjacent checkpoints are 99.8% the same bytes. The surviving tail band is
  144,400 / 145,058 / 145,575 / 146,072 / 146,110 / 146,343 / 146,539 /
  147,067 / ... — gaps of 34 to 1,000 tokens, each file 1.4–2.2 GB. The unique
  KV content of the whole folder is 150,939 tokens ≈ 2.26 GB; the folder is
  82.9 GB. **≈ 97% of disk bytes are repeated copies of the same KV, kept only
  to mark where a fork point is.**

## 8. Nuances learned the hard way

1. The engine can save only the live conversation, and a restore drops the live
  one without parking it.
2. A file is bound to the model files and the settings that change what the
  cells mean; the engine refuses others. A fingerprint change deletes the whole
  namespace's files.
3. One key owns one file: a save on the same last key deletes the older file.
4. Prompt bound: a file is usable only when its `tokens ≤ prompt`; there is no
  way to serve a shallower fork from a deeper file, so "keep only the newest
  checkpoint" would destroy fork restores.
5. Any change to the system prompt, tools, `reasoning_effort`, `thinking` or
  template kwargs changes the chain root, so every file of the old chain becomes
  unusable. An edit to an earlier message shares too little to restore anything.
  Dense checkpoints do not protect against context changes; they protect the
  exact turn-boundary landing of a fork.
6. A body over `--max-body-mib` is admitted by the model named in its prefix and
  streamed unbuffered: it is keyed by nothing and restores nothing.
7. Overlapping requests: the live conversation is forgotten until a request runs
  alone; requests are passed through untouched.
8. A client cancel mid-stream is not trusted as live; the restore finishes and
  the file stays.
9. The save holds the save lock; a queued request waits for it, which is why the
  idle save is capped at 32,768 tokens.
10. The shutdown save runs at SIGTERM within `--shutdown-s` (20 s); Strata
  completes a save cut off later, and the next start indexes it.
11. The proxy's RAM view assumes all traffic goes through it.
12. `vram_mux_re_prefill_tokens_total` counts chain keys, not prompt tokens
  (`cache.go` passes `len(keys)`): 6,687 for 67 misses = ~100 keys per miss,
  so the metric does not answer "what did a miss cost".
13. `chain.jsonl` keeps every commit line, including lines whose file is gone;
  `Load` filters them at startup. It grows ~400 KB per 800 commits.
14. RAM: 30 GB box, Strata resident 21.7 GiB idle, 29.3 GiB under a 179k
  session; the card is 24 GiB, filled by `--expert-cache auto`. Parking costs
  host RAM, so enabling it trades against the peak of a long session.
15. Write rate 107 GB/h ≈ 2.5 TB/day of flash wear, and 1.15 TB read. Disk:
  1.4 TB filesystem, 632 GB free, restore reads at 1.48 GB/s.

## 9. Where the value leaks (the numbers that frame the question)

* 69.1 GB of 82.9 GB are prefix aliases (fork points); 13.8 GB are last-key
  files.
* 97% of bytes are duplicate KV. The folder's information content is the set of
  fork points, each costing a full KV copy.
* Turnover ~47 min: a session idle longer than that loses everything. The 7-day
  age rule never fires, so "delete old sessions" is implemented as "evict
  whatever is oldest in a 47-minute window".
* One route monopolizes the disk; the 27B routes hold 0 bytes and pay 126 s per
  launch.
* Eviction ranks by last-use only. It cannot see: active-chain membership, depth
  (a shallow boundary serves a fork that will never happen again), chain roots,
  per-route value density, or namespace fairness.
* The cache knows which conversation is live and which are parked, per route; the
  store does not. The cache also knows every request's full key chain — the
  information for "this key is on an active conversation" is available and
  unused.

## 10. Questions for the discussion

1. **Eviction criterion.** Replace the single `byAge()` order with a rank:
   (a) last-key file of a conversation whose keys are in an active chain,
   (b) prefix alias whose key is in an active chain, (c) chain root,
   (d) everything else, ordered by tokens ascending (shallow first) then age.
   Active set: the store marks every key of every keyed request (`Mark`), with
   a half-life τ. Is the ranking right, and what τ and window W?
2. **Split TTL.** Prefix aliases expire in 24–48 h (they serve a fork window),
   last-key files keep 7 days. Does this beat the single age rule, and what
   values?
3. **Namespace fairness.** A per-namespace floor (llama ≥ 20 GiB) and per-chain
   quota. Is the fairness rule worth the complexity, and what split?
4. **Save density.** Keep the switch trigger (safety: a fork lands on the exact
   turn). Add a chain-wide check — skip when the deepest checkpoint of the
   request's own chain is within D tokens — and make D geometric (mirroring
   `--prompt-cache-spread`: gaps 2k, 4k, 8k, 16k back from the end). What is
   the right D, and is geometric thinning better than uniform on this workload?
5. **Delta snapshots.** The engine writes a whole slot snapshot and saves only
   the deepest checkpoint, so adjacent checkpoints duplicate 99.8%. Is a delta
   format feasible (a file holding only the tail tokens past a named base file,
   restore = base + tail)? The gain is ~100–400× on bytes per fork point; it
   needs engine support, and the store must keep base chains consistent.
6. **RAM tier.** Turn parking on (`--conversation-cache-mib 2048–4096`,
   `STRATA_PARK_ASYNC`, `STRATA_CKPT_VRAM_SLOTS=2`, `--prompt-cache 6`): the hot
   parent and its children live in RAM, disk writes fall to what RAM truly
   evicts, fork restores go from 1.1 s (disk) to 40 ms (VRAM). What is the RAM
   headroom on a 30 GB box peaking at 29.3 GiB?
7. **Cap.** 80 GiB is a software limit; the disk has 632 GB free. Is a bigger
   cap the right answer, and how large, with the turnover math
   (writes/hour ÷ store size = turnover period)?
8. **Measurement first.** Fix `re_prefill_tokens_total` to count prompt tokens,
   add `evicted_tokens_total{reason}` and `evicted_by_rank_total{rank}`, so
   "prefill seconds evicted" is measurable before tuning any of 1–7.
