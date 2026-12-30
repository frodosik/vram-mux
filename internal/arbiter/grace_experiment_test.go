package arbiter

import (
	"context"
	"flag"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

var (
	trialGrace = flag.Duration("lab-grace", 750*time.Millisecond, "candidate grace period")
	turnCost   = flag.Duration("lab-turn", 5*time.Second, "time spent on each simulated generation")
	swapCost   = flag.Duration("lab-swap", 15*time.Second, "simulated handoff cost")
	agentGap   = flag.Duration("lab-gap", 500*time.Millisecond, "time between a reply and the next request")
)

// Run with go test -v -count=1 ./internal/arbiter -run '^TestGraceMatrix$'
// Add -args -lab-gap=5s -lab-turn=10s -lab-swap=16s to change the workload.
// Both agents are sequential. A starts warm, B requests the card immediately.
// The real arbiter runs on a virtual clock. Charge the simulated swap at the
// front of the exclusive lease, so the other loop can enqueue while it runs.
// This measures time to service including swaps, not live inference latency.
func TestGraceMatrix(t *testing.T) {
	if *trialGrace <= 0 || *turnCost <= 0 || *swapCost < 0 || *agentGap <= 0 {
		t.Fatal("require positive grace, turn and gap and a nonnegative swap cost")
	}
	t.Logf("32 turns per route, turn=%s swap=%s gap=%s", *turnCost, *swapCost, *agentGap)
	for _, grace := range []time.Duration{0, *trialGrace} {
		for _, cap := range []int{3, 8, 16, 32} {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				c := &card{free: 20 << 30}
				ar, a, b := newTest(t, c, cap)
				ar.opt.ResidentGrace = grace
				last := a.model
				start := time.Now()
				run := func(model string, done chan<- []time.Duration) {
					var waits []time.Duration
					for i := range 32 {
						if i > 0 {
							time.Sleep(*agentGap)
						}
						arrived := time.Now()
						_, release, err := ar.Acquire(ctx, model)
						if err != nil {
							t.Errorf("acquire %s: %v", model, err)
							break
						}
						if last != model {
							time.Sleep(*swapCost)
							last = model
						}
						waits = append(waits, time.Since(arrived))
						time.Sleep(*turnCost)
						release()
					}
					done <- waits
				}
				left, right := make(chan []time.Duration, 1), make(chan []time.Duration, 1)
				go run(a.model, left)
				synctest.Wait()
				go run(b.model, right)
				wa, wb := <-left, <-right
				if len(wa) != 32 || len(wb) != 32 {
					t.Fatal("incomplete workload")
				}
				firstB := wb[0]
				slices.Sort(wa)
				slices.Sort(wb)
				swaps := loads(c.callsSince(0))
				t.Logf("grace=%s cap=%d swaps=%d elapsed=%s A(p90/max)=%s/%s B(first/p90/max)=%s/%s/%s",
					grace, cap, swaps, time.Since(start), wa[28], wa[31], firstB, wb[28], wb[31])
				if *agentGap > grace && *agentGap < *turnCost && swaps != 63 {
					t.Errorf("each follow-up missed grace while the peer held the card, got %d swaps, want 63", swaps)
				}
			})
		}
	}
}
