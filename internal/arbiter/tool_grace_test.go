package arbiter

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// Two siblings on different engines, one warm, while the parent is idle.
// Charge a simulated load at the front of the exclusive lease, allowing
// the peer to queue during the delay. Both siblings issue six requests.
func TestToolGraceSiblings(t *testing.T) {
	for _, tc := range []struct {
		name          string
		grace, gap    time.Duration
		loads         int
		elapsed, peak time.Duration
	}{
		{"off", 0, 5 * time.Second, 11, 236 * time.Second, 32 * time.Second},
		{"short tools", 6 * time.Second, 5 * time.Second, 7, 192 * time.Second, 42 * time.Second},
		{"long tools off", 0, 12 * time.Second, 11, 236 * time.Second, 25 * time.Second},
		{"long tools", 6 * time.Second, 12 * time.Second, 11, 236 * time.Second, 25 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				c := &card{free: 20 << 30}
				ar, a, b := newTest(t, c, 32)
				ar.opt.ToolGrace = tc.grace
				last := a.model
				start := time.Now()
				done := make(chan time.Duration, 2)
				run := func(model string) {
					var peak time.Duration
					for i := range 6 {
						if i > 0 {
							time.Sleep(tc.gap)
						}
						arrived := time.Now()
						_, release, err := ar.AcquireTurn(ctx, model, i != 0)
						if err != nil {
							t.Error(err)
							break
						}
						if last != model {
							time.Sleep(16 * time.Second)
							last = model
						}
						peak = max(peak, time.Since(arrived))
						time.Sleep(5 * time.Second)
						release(i < 5)
					}
					done <- peak
				}
				go run(a.model)
				synctest.Wait()
				go run(b.model)
				peak := max(<-done, <-done)
				n := loads(c.callsSince(0))
				t.Logf("loads=%d elapsed=%v peak wait=%v", n, time.Since(start), peak)
				if n != tc.loads || time.Since(start) != tc.elapsed || peak != tc.peak {
					t.Fatalf("want %d loads, elapsed %v, peak %v", tc.loads, tc.elapsed, tc.peak)
				}
			})
		})
	}
}

func TestToolGraceDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ar, a, b := newTest(t, &card{free: 20 << 30}, 32)
		ar.opt.ToolGrace = 6 * time.Second
		turn := func(model string, returning bool) func(bool) {
			_, release, err := ar.AcquireTurn(ctx, model, returning)
			if err != nil {
				t.Fatal(err)
			}
			return release
		}
		turn(a.model, false)(true)
		turn(a.model, true)(true)
		start := time.Now()
		time.Sleep(time.Second)
		ready := make(chan func(bool), 1)
		go func() {
			_, release, err := ar.AcquireTurn(ctx, b.model, true)
			if err != nil {
				t.Error(err)
			}
			ready <- release
		}()
		synctest.Wait()
		time.Sleep(time.Second)
		turn(a.model, true)(true)
		release := <-ready
		if got := time.Since(start); got != 6*time.Second {
			t.Fatalf("handoff at %v, want the original deadline", got)
		}
		release(false)
		now := time.Now()
		turn(a.model, true)(true)
		turn(b.model, false)(true)
		if time.Since(now) != 0 {
			t.Fatal("ordinary completion or new prompt incurred tool grace")
		}
		turn(b.model, true)(true)
		aborted, abort := context.WithTimeout(ctx, time.Second)
		if _, _, err := ar.AcquireTurn(aborted, a.model, true); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected cancellation during tool grace, got %v", err)
		}
		abort()
		if ar.graceWake != nil || ar.Resident() != b.id {
			t.Fatal("cancellation left a timer or changed the resident")
		}
	})
}

func TestToolGraceNewPromptEndsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ar, a, b := newTest(t, &card{free: 20 << 30}, 32)
		ar.opt.ToolGrace = time.Minute
		for _, returning := range []bool{false, true} {
			_, release, err := ar.AcquireTurn(ctx, a.model, returning)
			if err != nil {
				t.Fatal(err)
			}
			release(true)
		}
		first := make(chan func(bool), 1)
		go func() {
			_, release, err := ar.AcquireTurn(ctx, b.model, true)
			if err != nil {
				t.Error(err)
			}
			first <- release
		}()
		synctest.Wait()
		if ar.graceWake == nil {
			t.Fatal("expected tool wait")
		}
		start := time.Now()
		prompt := do(ctx, ar, b.model)
		(<-first)(false)
		admittedAt(t, prompt)
		prompt.release()
		if time.Since(start) != 0 {
			t.Fatal("a new prompt should end the extra delay while preserving FIFO")
		}
	})
}
