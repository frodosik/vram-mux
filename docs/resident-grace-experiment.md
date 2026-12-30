# Comparing resident grace and streak limits offline

Run the same two sequential clients with grace disabled and enabled at caps of 3, 8, 16 and 32. No GPU, backend or session directory is needed.

```sh
go test -count=1 -v ./internal/arbiter -run '^TestGraceMatrix$' -args \
  -lab-turn=5s -lab-swap=15s -lab-gap=500ms -lab-grace=750ms
```

Repeat with `-lab-gap=5s`. Compare each candidate to the zero-grace row **at the same cap** to isolate the effect of grace. Then compare caps while holding grace fixed.

- Each agent makes 32 requests to its own route with a fixed delay after each reply. A starts warm and B immediately competes. The arbiter, queue and grace timers run on a virtual clock with one slot per route. Fake engines charge the same handoff time in both directions at the start of the new lease. This approximates the cost of a swap while allowing a peer to queue during the delay.
- `swaps` counts loads. `elapsed` measures completion of the whole batch. Waits run from request submission to the start of simulated generation, including any handoff. The nearest-rank p90 is the 29th of 32 sorted waits. Three long waits can be invisible in p90. Check the first wait of B and the maximum wait of **both** agents before choosing a cap.
- Sweep plausible gap and turn lengths, including gaps above the grace period. A miss can add a full grace period with no saved load. The model omits overlapping callers on the same route, retries, variable service times, cache changes and client cancellation. It does not predict production throughput.

For a workload comparison, use matching periods with active demand for both routes. Report swaps per completed request, total handoff time, first wait after a route change, long waits, cancellations and completed work. Keep client request data local. The proxy emits the request log at completion. Subtracting `ms` approximates the start of body reading, before admission. Gaps between log lines alone combine queueing, generation and tool time. Overlapping callers on a route cannot be assigned to individual agents from the route field alone.
