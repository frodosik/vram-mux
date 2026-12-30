package arbiter

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// Each agent issues its next request only after doing some tool work. The
// engines swap instantly here, so count actual load calls rather than assume
// a particular machine's cold load time.
func TestResidentGraceAgentLoops(t *testing.T) {
	for _, tc := range []struct {
		grace     time.Duration
		wantLoads int
		firstWait time.Duration
	}{
		{0, 11, 200 * time.Millisecond},
		{750 * time.Millisecond, 3, 800 * time.Millisecond},
	} {
		t.Run(tc.grace.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				c := &card{free: 20 << 30}
				ar, a, b := newTest(t, c, 3)
				ar.opt.ResidentGrace = tc.grace
				start := time.Now()
				wait := make(chan time.Duration, 2)
				run := func(model string) {
					var first time.Duration
					for i := range 6 {
						if i > 0 {
							time.Sleep(100 * time.Millisecond)
						}
						_, release, err := ar.Acquire(ctx, model)
						if err != nil {
							t.Errorf("acquire %s: %v", model, err)
							break
						}
						if i == 0 {
							first = time.Since(start)
						}
						time.Sleep(200 * time.Millisecond)
						release()
					}
					wait <- first
				}
				go run(a.model)
				synctest.Wait() // A holds the first turn before B arrives.
				go run(b.model)
				firstB := max(<-wait, <-wait)
				n := loads(c.callsSince(0))
				t.Logf("12 turns, %d loads, second agent first wait %v", n, firstB)
				if n != tc.wantLoads || firstB != tc.firstWait {
					t.Fatalf("want %d loads and %v first wait", tc.wantLoads, tc.firstWait)
				}
			})
		})
	}
}

func TestResidentGraceDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ar, a, b := newTest(t, &card{free: 20 << 30}, 3)
		ar.opt.ResidentGrace = time.Second
		start := time.Now()
		first := do(ctx, ar, a.model)
		admittedAt(t, first)
		first.release()
		time.Sleep(100 * time.Millisecond)
		gone, leave := context.WithCancel(ctx)
		r := do(gone, ar, b.model)
		synctest.Wait()
		time.Sleep(100 * time.Millisecond)
		leave()
		if err := <-r.err; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiter: %v", err)
		}
		if ar.graceWake != nil {
			t.Fatal("empty queue retained a timer")
		}
		// A later arrival waits only the remainder of the original gap.
		next := do(ctx, ar, b.model)
		admittedAt(t, next)
		if got := time.Since(start); got != time.Second {
			t.Fatalf("handoff at %v, want 1s from release", got)
		}
		// The resident returns during the gap and starts a fresh deadline.
		next.release()
		backlog := do(ctx, ar, a.model)
		time.Sleep(500 * time.Millisecond)
		follow := do(ctx, ar, b.model)
		admittedAt(t, follow)
		follow.release()
		admittedAt(t, backlog)
		if got := time.Since(start); got != 2500*time.Millisecond {
			t.Fatalf("handoff at %v, want 2.5s after a fresh gap", got)
		}
		backlog.release()
		time.Sleep(2 * time.Second)
		idle := time.Now()
		back := do(ctx, ar, b.model)
		admittedAt(t, back)
		if got := time.Since(idle); got != 0 {
			t.Fatalf("extra grace after idle: %v", got)
		}
		back.release()
	})
}

func TestResidentGraceDrainsSlots(t *testing.T) {
	for _, tc := range []struct {
		name            string
		cap             int
		grace, wantWait time.Duration
	}{
		{"disabled", 3, 0, 0},
		{"capped", 2, time.Second, 0},
		{"last release", 3, time.Second, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				c := &card{free: 20 << 30}
				base, a, b := newTest(t, c, tc.cap)
				opt := base.opt
				a.slots, opt.Routes[0].Slots = 2, 2
				opt.InitialResident = a.id
				opt.ResidentGrace = tc.grace
				ar := New(opt)
				one := do(ctx, ar, a.model)
				admittedAt(t, one)
				two := do(ctx, ar, a.model)
				admittedAt(t, two)
				other := do(ctx, ar, b.model)
				synctest.Wait()
				one.release()
				time.Sleep(2 * time.Second)
				if calls := c.callsSince(0); len(calls) != 0 {
					t.Fatalf("swap during live turn: %v", calls)
				}
				start := time.Now()
				two.release()
				admittedAt(t, other)
				if got := time.Since(start); got != tc.wantWait {
					t.Fatalf("wait after drain %v, want %v", got, tc.wantWait)
				}
				other.release()
			})
		})
	}
}
