# Acquire attribution — 2026-12-17

Question (handoff item 5): why does `Acquire` take tens of seconds?
Candidates: VRAM gate contention, `drain-wait-s=300`, `load-timeout-s=600`, yield-save-before-swap.

## Answer: FIFO queue drain on a saturated single-slot arbiter

Not the gate, not the drain, not the load. Window: 20:10:21–21:58 CET (snapshot at 21:58),
`/home/user/Strata-data/logs/vram-mux.log`, n=375 request lines, single instance (pid 727727,
launched 20:09:52).

1. **Serialization is exact.** For all 374 consecutive request pairs, request *i*'s acquire ends
   within ±1 s of request *i-1*'s log line (its slot release). Example: idx=128 acquire-end
   20:48:42.758 vs prev end 20:48:42.771 (−13 ms); idx=129: +2 ms. Acquire time *is* the wait
   behind everyone ahead in the queue.
2. **The card is saturated.** Slot occupancy = sum(ms−acquire)/window = 1.00 over a 6495 s
   window. Implied depth at p50: acquire p50 108.4 s ÷ service p50 11.8 s ≈ 9.2; live gauge
   `vram_mux_queue_length` = 6 at 127.0.0.1:18082/metrics (21:1x CET). Consistent.
3. **Zero swaps in the window.** Last swap line: 20:10:06, cold load 10914 ms — which equals the
   first request's `acquire_ms=10914` exactly. All 375 requests are on resident route
   `citron/Swift-Qwen4-35B-A3B`. Zero "not enough VRAM" / "yield refused" / "load refused" /
   "not admitted" lines after 20:10 (the 61 VRAM warnings and 11 load refusals in the log are all
   pre-restart, build v0.2.0-12).

## What the queue drains (service time, post-acquire work)

| action/reason | n | post-acq p50 | p95 | ms/token p50 | acquire p50 |
|---|---|---|---|---|---|
| disk/restored | 313 | 10.8 s | 27.9 s | 0.132 | 106.6 s |
| miss/no_copy | 49 | 31.0 s | 72.8 s | 0.484 | 114.5 s |
| miss/restore_failed | 13 | 41.2 s | 100.8 s | 0.308 | 102.7 s |

Acquire p50 is uniform across actions — queue position dominates, not the work type. The
historical tail (events.jsonl: worst 702471 ms at 148514 tokens, 4.7 ms/token) is the same
mechanism: a deep queue behind misses at 0.38 ms/token.

## Candidates, refuted with data

- **VRAM gate vs the six llama routes:** no swaps and no VRAM warnings in the window; the
  contention the handoff hypothesized did not occur (single-route resident the whole window).
- **drain-wait-s=300:** zero "yield refused"; real swaps complete in 8.5–34.7 s (16 swap lines
  in the log), and `/metrics` swap_seconds p50=20 s. The cap never binds.
- **load-timeout-s=600:** zero load timeouts in the window.

## Recommendation

None of the three offered levers fixes the measured bottleneck: flag tuning is refuted (caps
never bind), route placement is moot (single-route window, zero churn), and sub-phase timers
inside `Acquire` add little — queue drain is already proven by release alignment (374/374 pairs)
and the swap path is already measured by swap log lines plus swap_seconds.

The one measured lever is **cache hit rate**: a miss costs 2.3–3.7× a restored request to serve
(0.31–0.48 vs 0.13 ms/token) and every miss lengthens the queue for everything behind it.
Miss share in the window: 62/375 = 17%, with `restore_failed` (n=13) the worst service. If the
owner wants the acquire tail down, the target is restore reliability, not arbiter flags.
Bounded-queue admission (e.g. 429 past a depth cap) is a product change — out of my surface,
for @coder/@owner to weigh.

Missing signal, stated as such: `prepare_ms`/`acquire_ms` are per-request log fields only, not
`/metrics` gauges (handoff item 6), so the collector cannot trend them between log parses.