package arbiter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/frodosik/vram-mux/internal/engine"
)

// card is the shared GPU: both routes need the same bytes.
type card struct {
	mu    sync.Mutex
	free  int64
	calls []string
}

func (c *card) setFree(n int64) { c.mu.Lock(); c.free = n; c.mu.Unlock() }

func (c *card) freeBytes() (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.free, nil
}

func (c *card) record(s string) { c.mu.Lock(); c.calls = append(c.calls, s); c.mu.Unlock() }

func (c *card) callsSince(n int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls[n:]...)
}

// fakeEngine is one (backend, model) identity. It records every call the
// arbiter makes, so a test can see the order of the handoff.
type fakeEngine struct {
	id, model   string
	card        *card
	mu          sync.Mutex
	loaded      bool
	loadErr     error
	loadErrs    []error // one-shot errors tried before loadErr, for retry tests
	unloadErr   error
	saveTokens  int
	restoreToke int
	slots       int // sessions multiplexed; 0: the engine holds none reported
}

// Slots makes fakeEngine a multiplexer: a test sets slots to give the route
// concurrency, and leaves it 0 to test the clamp to one.
func (f *fakeEngine) Slots() int { return f.slots }

// loads counts the load calls the card recorded.
func loads(calls []string) (n int) {
	for _, c := range calls {
		if strings.HasPrefix(c, "load ") {
			n++
		}
	}
	return n
}

func (f *fakeEngine) ID() string    { return f.id }
func (f *fakeEngine) Model() string { return f.model }

func (f *fakeEngine) Status(context.Context) (engine.Status, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return engine.Status{Loaded: f.loaded}, nil
}

func (f *fakeEngine) Fingerprint(context.Context) (string, error) { return "fp-" + f.id, nil }

func (f *fakeEngine) CacheInfo(context.Context) (engine.CacheInfo, error) {
	return engine.CacheInfo{}, nil
}

func (f *fakeEngine) Save(_ context.Context, name string) (int, int64, error) {
	f.card.record("save " + f.id + " " + name)
	return f.saveTokens, 1000, nil
}

func (f *fakeEngine) Restore(_ context.Context, name string) (int, int64, error) {
	f.card.record("restore " + f.id + " " + name)
	return f.restoreToke, 1000, nil
}

func (f *fakeEngine) Load(_ context.Context) error {
	f.card.record("load " + f.id)
	f.mu.Lock()
	err := f.loadErr
	if len(f.loadErrs) > 0 {
		err, f.loadErrs = f.loadErrs[0], f.loadErrs[1:]
	}
	if err != nil {
		f.mu.Unlock()
		return err
	}
	f.loaded = true
	f.mu.Unlock()
	return nil
}

func (f *fakeEngine) Unload(_ context.Context, wait time.Duration) error {
	f.card.record("unload " + f.id + " " + wait.String())
	if f.unloadErr != nil {
		return f.unloadErr
	}
	f.mu.Lock()
	f.loaded = false
	f.mu.Unlock()
	return nil
}

func (f *fakeEngine) Wake(context.Context) error { f.card.record("wake " + f.id); return nil }

func (f *fakeEngine) VramFree(context.Context) (int64, error) { return f.card.freeBytes() }

func (f *fakeEngine) IsUnloaded(error) bool { return false }

// newTest builds an arbiter over two routes on one card, with no waiting: the
// tests drive admissions by hand.
func newTest(t *testing.T, card *card, streak int) (*Arbiter, *fakeEngine, *fakeEngine) {
	t.Helper()
	a, b := &fakeEngine{id: "strata/flash", model: "flash", card: card}, &fakeEngine{id: "llama/27b", model: "27b", card: card}
	a.loaded, b.loaded = true, false
	ar := New(Options{
		Routes: []Route{
			{ID: a.id, Model: a.model, Namespace: "aaaaaaaaaaaa", Engine: a},
			{ID: b.id, Model: b.model, Namespace: "bbbbbbbbbbbb", Engine: b},
		},
		MaxResidentStreak: streak,
		DrainWait:         300 * time.Second,
		LoadTimeout:       30 * time.Second,
		VRAMMargin:        1 << 30,
		VRAMFree:          card.freeBytes,
		PollInterval:      10 * time.Millisecond,
		Log:               slog.New(slog.NewJSONHandler(quietWriter{}, nil)),
	})
	return ar, a, b
}

type quietWriter struct{}

func (quietWriter) Write(p []byte) (int, error) { return len(p), nil }

// request drives one Acquire and reports the route it was admitted to.
type request struct {
	model    string
	admitted chan string
	err      chan error
	release  func()
}

func do(ctx context.Context, ar *Arbiter, model string) *request {
	r := &request{model: model, admitted: make(chan string, 1), err: make(chan error, 1)}
	go func() {
		rt, rel, err := ar.Acquire(ctx, model)
		if err != nil {
			r.err <- err
			return
		}
		r.release = rel
		r.admitted <- rt.Model
	}()
	return r
}

// doQueued launches one request and returns once its waiter is in the queue, so
// a test builds the queue in the order it launches. A bare do() appends in
// goroutine start order, which is not launch order: a test that read the queue
// as launch order hung when the scheduler started the goroutines in another
// order. The request is queued, so its waiter is counted, and the launches are
// serial, so a growth of one belongs to this request.
func doQueued(t *testing.T, ar *Arbiter, model string) *request {
	t.Helper()
	ar.mu.Lock()
	before := len(ar.queued)
	ar.mu.Unlock()
	r := do(context.Background(), ar, model)
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		ar.mu.Lock()
		got := len(ar.queued)
		ar.mu.Unlock()
		if got > before {
			return r
		}
	}
	t.Fatalf("the request for %s never reached the queue", model)
	return nil
}

// admittedAt admits r's request and returns the route, keeping the release for
// the test to run at the end.
// admittedAt waits for r's request to be admitted and returns the model of the
// route it got. A release keeps the card busy: a request that is admitted and
// not released holds the queue behind it, which is how the tests set up the
// resident-drain order deterministically.
func admittedAt(t *testing.T, r *request) string {
	t.Helper()
	select {
	case model := <-r.admitted:
		return model
	case err := <-r.err:
		t.Fatalf("admission failed: %v", err)
		return ""
	}
}

// awaitQueued waits until n requests are parked in the queue, so a test knows
// the requests it launched are all waiting before it reads the queue rule's
// outcome.
func awaitQueued(t *testing.T, ar *Arbiter, n int) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		ar.mu.Lock()
		got := len(ar.queued)
		ar.mu.Unlock()
		if got == n {
			return
		}
	}
	t.Fatalf("the queue never reached %d waiting requests", n)
}

func notAdmitted(t *testing.T, r *request, what string) {
	t.Helper()
	select {
	case model := <-r.admitted:
		t.Fatalf("%s: the card moved to %s", what, model)
	case err := <-r.err:
		t.Fatalf("%s: admission failed: %v", what, err)
	default:
	}
}

// The queue rule, end to end: the resident's queued turn runs first, the swap
// runs once, in the fixed order, and the card ends on the route that asked for it.
func TestResidentDrainsBeforeASwap(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, a, b := newTest(t, c, 32)
	ar.resident = a.id // flash-next is resident, as a parent's child runs

	first := do(context.Background(), ar, "flash")
	if admittedAt(t, first) != "flash" {
		t.Fatal("the resident's own turn was not admitted")
	}
	second := do(context.Background(), ar, "flash")
	awaitQueued(t, ar, 1)
	parent := do(context.Background(), ar, "27b")
	awaitQueued(t, ar, 2)
	notAdmitted(t, parent, "the 27B route")

	order := []string{"flash"}
	first.release()
	if m := admittedAt(t, second); m != "flash" {
		t.Fatalf("the resident's queued turn went to %s", m)
	}
	order = append(order, "flash")
	second.release()
	if m := admittedAt(t, parent); m != "27b" {
		t.Fatalf("the parent went to %s", m)
	}
	order = append(order, "27b")
	parent.release()

	if order[0] != "flash" || order[1] != "flash" || order[2] != "27b" {
		t.Fatalf("admitted %v, want the resident's turns, then the swap", order)
	}
	want := []string{"unload " + a.id + " 5m0s", "load " + b.id}
	if got := c.callsSince(0); len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("card calls %v, want the resident unloaded, then the new route loaded", got)
	}
	if ar.Resident() != b.id {
		t.Errorf("resident is %q, want %q", ar.Resident(), b.id)
	}
}

// The point of the rule: parent and child share one card, and the card moves
// once per exchange, not once per turn.
func TestNoOscillation(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, _, _ := newTest(t, c, 32)
	ar.resident = "strata/flash"
	callsBefore := len(c.callsSince(0))

	var order []string
	for i := 0; i < 3; i++ {
		child1 := do(context.Background(), ar, "flash")
		order = append(order, admittedAt(t, child1))
		child2 := doQueued(t, ar, "flash")
		parent := doQueued(t, ar, "27b")
		notAdmitted(t, parent, fmt.Sprintf("round %d", i))
		child1.release()
		order = append(order, admittedAt(t, child2))
		child2.release()
		order = append(order, admittedAt(t, parent))
		parent.release()
	}
	wantOrder := []string{"flash", "flash", "27b", "flash", "flash", "27b", "flash", "flash", "27b"}
	if strings.Join(order, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("admitted %v, want %v", order, wantOrder)
	}
	loads := 0
	for _, call := range c.callsSince(callsBefore) {
		if strings.HasPrefix(call, "load ") {
			loads++
		}
	}
	// Each exchange is one swap, never a load per turn: 3 parent turns move the
	// card 3 times, and flash is loaded back 2 times.
	if loads != 5 {
		t.Errorf("%d loads for 6 child + 3 parent turns, want one swap per exchange", loads)
	}
}

// A streak cap with no other route waiting must not wedge the only route in
// use: after exactly MaxResidentStreak admissions the resident's queued turns
// were never picked again because every picker skipped the resident and found
// no other route to choose.
func TestStreakCapDoesNotStallTheResidentWhenNoOtherRouteWaits(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, a, _ := newTest(t, c, 32)
	ar.resident = a.id
	ar.streak = 32 // at the cap

	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		r := do(ctx, ar, "flash")
		select {
		case m := <-r.admitted:
			if m != "flash" {
				cancel()
				t.Fatalf("round %d: admitted %s, want flash", i, m)
			}
			r.release()
			cancel()
		case err := <-r.err:
			cancel()
			t.Fatalf("round %d: admission failed: %v", i, err)
		case <-time.After(500 * time.Millisecond):
			cancel()
			t.Fatalf("round %d: the resident request was not admitted at the streak cap with no other route waiting", i)
		}
	}
}

// A route cannot starve the card: the streak cap admits the waiter while the
// resident still has turns queued.
func TestStreakCapBreaksStarvation(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, _, b := newTest(t, c, 2)
	ar.resident = "strata/flash"

	first := do(context.Background(), ar, "flash")
	if admittedAt(t, first) != "flash" {
		t.Fatal("the resident's turn was not admitted")
	}
	queued := make([]*request, 3)
	for i := range queued {
		queued[i] = doQueued(t, ar, "flash")
	}
	parent := doQueued(t, ar, "27b")
	notAdmitted(t, parent, "the parent before the cap")

	order := []string{"flash"}
	first.release()
	order = append(order, admittedAt(t, queued[0]))
	queued[0].release()
	// The streak is at the cap: the parent is admitted while three flash turns are
	// still queued. The card runs one request at a time, so it comes in as soon as
	// the resident's turn releases.
	order = append(order, admittedAt(t, parent))
	parent.release()
	for i := 1; i < 3; i++ {
		order = append(order, admittedAt(t, queued[i]))
		queued[i].release()
	}
	if order[2] != "27b" {
		t.Fatalf("admitted %v, want the parent after exactly 2 resident turns", order)
	}
	if ar.Resident() != "strata/flash" {
		t.Errorf("resident %q, want the route the queue returns to", ar.Resident())
	}
	_ = b
}

// A canceled waiter leaves no phantom in the queue: once its request ends, the
// next request of the resident drains straight through.
func TestCanceledWaitLeavesNoPhantom(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, _, _ := newTest(t, c, 32)
	ar.resident = "strata/flash"

	hold := do(context.Background(), ar, "flash")
	if admittedAt(t, hold) != "flash" {
		t.Fatal("the resident's turn was not admitted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	waiter := do(ctx, ar, "27b")
	awaitQueued(t, ar, 1)
	cancel()
	if err := <-waiter.err; err == nil {
		t.Fatal("a canceled waiter was admitted")
	}
	hold.release()
	next := do(context.Background(), ar, "flash")
	if m := admittedAt(t, next); m != "flash" {
		t.Fatalf("admitted %s", m)
	}
	next.release()
	if ar.Resident() != "strata/flash" {
		t.Errorf("resident %q, want the one that never yielded", ar.Resident())
	}
}

func TestSwapOrderSaveUnloadLoad(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, a, b := newTest(t, c, 32)
	ar.resident = a.id
	ar.opt.SaveLive = func(_ context.Context, r Route) { a.card.record("yield " + r.ID) }

	r := do(context.Background(), ar, "27b")
	if m := <-r.admitted; m != "27b" {
		t.Fatalf("admitted %s", m)
	}
	want := []string{"yield " + a.id, "unload " + a.id + " 5m0s", "load " + b.id}
	if got := c.callsSince(0); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("card calls %v, want the save, the unload, then the load", got)
	}
	r.release()
}

func TestVRAMGateWaitsForFreeMemory(t *testing.T) {
	c := &card{free: 2 << 20} // almost nothing free
	ar, _, b := newTest(t, c, 32)
	ar.opt.Routes[1].Need = 18 << 30
	ar.resident = "strata/flash"

	r := do(context.Background(), ar, "27b")
	select {
	case m := <-r.admitted:
		t.Fatalf("admitted %s with no VRAM free", m)
	case <-time.After(200 * time.Millisecond):
	}
	// The unload runs first, since it is what frees the VRAM; the load waits for
	// the gate, so nothing is loaded while the card is full.
	if n := loads(c.callsSince(0)); n != 0 {
		t.Errorf("card calls %v, want no load while the VRAM is short", c.callsSince(0))
	}
	c.setFree(20 << 30) // the unload freed the card
	if m := <-r.admitted; m != "27b" {
		t.Fatalf("admitted %s", m)
	}
	if got := c.callsSince(0); len(got) != 2 || got[0] != "unload strata/flash 5m0s" || got[1] != "load "+b.id {
		t.Errorf("card calls %v, want the unload, then the load after the gate opened", got)
	}
	r.release()
}

// A load refused after the old model was unloaded leaves the card idle: the old
// route no longer holds it, and saying it does made the client read "GPU busy"
// while the card was empty. The error names the load failure for the proxy.
func TestLoadRefusalLeavesCardIdle(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, a, b := newTest(t, c, 32)
	b.loadErr = &engine.SlotError{Status: 503, Message: "GPU busy, retry after 30"}
	ar.resident = a.id

	r := do(context.Background(), ar, "27b")
	err := <-r.err
	if err == nil {
		t.Fatal("the swap reported success")
	}
	var lf *LoadFailed
	if !errors.As(err, &lf) || lf.Route != b.id || lf.Model != b.model {
		t.Errorf("error %v, want a *LoadFailed for %s", err, b.id)
	}
	if ar.Resident() != "" {
		t.Errorf("resident %q after the old model was unloaded, want the card idle", ar.Resident())
	}
	// the queue is clean: the next request drains straight through
	next := do(context.Background(), ar, "flash")
	if m := <-next.admitted; m != "flash" {
		t.Fatalf("admitted %s", m)
	}
	next.release()
}

// A waiter that a pick marked chosen and busy, then its client disappeared
// before it resumed, must release the card: otherwise every other waiter parks
// forever behind a request that is gone.
func TestCanceledChosenWaiterReleasesTheCard(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, a, _ := newTest(t, c, 32)
	ar.resident = a.id
	ar.busy = true // keep the waiter parked, as a running request would

	ctx, cancel := context.WithCancel(context.Background())
	w := do(ctx, ar, "27b")
	awaitQueued(t, ar, 1)

	// Simulate another waiter's pick choosing w while w is still parked.
	ar.mu.Lock()
	ar.busy = false
	ar.pick()
	ar.mu.Unlock()
	cancel()

	select {
	case err := <-w.err:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiter error %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the canceled chosen waiter did not return")
	}
	ar.mu.Lock()
	busy := ar.busy
	ar.mu.Unlock()
	if busy {
		t.Fatal("the canceled chosen waiter left the card busy")
	}
	next := do(context.Background(), ar, "flash")
	if m := admittedAt(t, next); m != "flash" {
		t.Fatalf("admitted %s after the canceled pick", m)
	}
	next.release()
}

// A load retry called with a bounded context returns the caller's context
// error, not the last connection error, when that context ends.
func TestLoadRetryHonorsCancellation(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, _, b := newTest(t, c, 32)
	ar.opt.LoadRetry = 5 * time.Second
	b.loadErr = &url.Error{Op: "Post", URL: "http://127.0.0.1:8001/models/load", Err: syscall.ECONNREFUSED}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := ar.loadWithRetry(ctx, ar.byID[b.id])
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("canceled retry error %v, want context.DeadlineExceeded", err)
	}
}

// cancelingLoadEngine simulates a llama.cpp router whose child keeps loading
// after the caller's context is canceled: it marks the model loaded on either
// path, and returns the context error if the caller cancels.
type cancelingLoadEngine struct {
	*fakeEngine
	started chan struct{}
	release chan struct{}
}

func (e *cancelingLoadEngine) Load(ctx context.Context) error {
	e.card.record("load " + e.id)
	close(e.started)
	select {
	case <-e.release:
		e.mu.Lock()
		e.loaded = true
		e.mu.Unlock()
		return nil
	case <-ctx.Done():
		e.mu.Lock()
		e.loaded = true
		e.mu.Unlock()
		return ctx.Err()
	}
}

// Once a swap has started, a canceled client must not abort the load that the
// engine will finish anyway: the model ends loaded and resident, not ownerless
// on the card.
func TestSwapFinishesLoadAfterClientCancel(t *testing.T) {
	c := &card{free: 20 << 30}
	a := &fakeEngine{id: "strata/flash", model: "flash", card: c, loaded: true}
	base := &fakeEngine{id: "llama/27b", model: "27b", card: c}
	b := &cancelingLoadEngine{fakeEngine: base, started: make(chan struct{}), release: make(chan struct{})}
	ar := New(Options{
		Routes: []Route{
			{ID: a.id, Model: a.model, Namespace: "aaaaaaaaaaaa", Engine: a},
			{ID: base.id, Model: base.model, Namespace: "bbbbbbbbbbbb", Engine: b},
		},
		MaxResidentStreak: 32, LoadTimeout: 30 * time.Second, VRAMMargin: 0,
		VRAMFree: c.freeBytes, PollInterval: 10 * time.Millisecond,
		Log: slog.New(slog.NewJSONHandler(quietWriter{}, nil)),
	})
	ar.resident = a.id
	ctx, cancel := context.WithCancel(context.Background())
	r := do(ctx, ar, "27b")
	select {
	case <-b.started:
	case <-time.After(2 * time.Second):
		t.Fatal("the load did not start")
	}
	cancel()
	// Let the old, un-detached path observe the cancellation before the engine
	// finishes loading.
	time.Sleep(20 * time.Millisecond)
	close(b.release)
	select {
	case m := <-r.admitted:
		if m != "27b" {
			t.Fatalf("admitted %s, want 27b", m)
		}
		r.release()
	case err := <-r.err:
		t.Fatalf("the detached swap failed on a canceled client: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("the swap did not finish")
	}
	if ar.Resident() != base.id {
		t.Errorf("resident %q after the canceled swap, want %s", ar.Resident(), base.id)
	}
}

// A model already loaded on its engine while the arbiter believes the card is
// idle is adopted, not re-loaded behind a VRAM gate that it is itself filling.
func TestSwapAdoptsLoadedTargetWhenCardIsIdle(t *testing.T) {
	c := &card{free: 5 << 30}
	ar, a, b := newTest(t, c, 32)
	ar.opt.LoadTimeout = 100 * time.Millisecond
	ar.resident = ""
	a.loaded = false
	b.loaded = true
	// Update the route copies the arbiter uses so the VRAM gate would reject a load.
	r := ar.byID[b.id]
	r.Need = 18 << 30
	ar.byID[r.ID] = r
	ar.byModel[r.Model] = r
	ar.opt.Routes[1].Need = r.Need

	req := do(context.Background(), ar, b.model)
	select {
	case m := <-req.admitted:
		if m != b.model {
			t.Fatalf("admitted %s, want %s", m, b.model)
		}
		req.release()
	case err := <-req.err:
		t.Fatalf("an already-loaded target was denied: %v", err)
	case <-time.After(500 * time.Millisecond):
		t.Fatal("an already-loaded target was not adopted")
	}
	if ar.Resident() != b.id {
		t.Errorf("resident %q, want %s", ar.Resident(), b.id)
	}
	if calls := c.callsSince(0); len(calls) != 0 {
		t.Errorf("card calls %v, want none: the loaded target is adopted as it is", calls)
	}
}

// A route that is loaded on the card while the arbiter believes the card is
// idle is found and unloaded before the requested route is loaded.
func TestSwapReconcilesHiddenLoadedRoute(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, a, b := newTest(t, c, 32)
	ar.resident = ""

	req := do(context.Background(), ar, b.model)
	if m := admittedAt(t, req); m != b.model {
		t.Fatalf("admitted %s, want %s", m, b.model)
	}
	req.release()
	if ar.Resident() != b.id {
		t.Errorf("resident %q, want %s", ar.Resident(), b.id)
	}
	want := []string{"unload " + a.id + " 5m0s", "load " + b.id}
	got := c.callsSince(0)
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("card calls %v, want %v", got, want)
	}
}

// A transient engine-unreachable load (connection refused while the router is
// starting) is retried, and the request proceeds without a 503 or a manual retry.
func TestTransientLoadFailureIsRetried(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, a, b := newTest(t, c, 32)
	ar.opt.LoadRetry = time.Second
	ar.resident = a.id
	refused := &url.Error{Op: "Post", URL: "http://127.0.0.1:8001/models/load", Err: syscall.ECONNREFUSED}
	b.loadErrs = []error{refused, refused}

	r := do(context.Background(), ar, "27b")
	if m := admittedAt(t, r); m != "27b" {
		t.Fatalf("admitted %s after the engine came back", m)
	}
	r.release()
	if ar.Resident() != b.id {
		t.Errorf("resident %q, want %s", ar.Resident(), b.id)
	}
	if n := loads(c.callsSince(0)); n != 3 {
		t.Errorf("load attempts %d, want the two refused attempts and the successful one", n)
	}
}

// When the engine never answers within the retry window, the request fails with
// the load failure (not a false "GPU busy"), and the card stays idle for the next
// request.
func TestTransientLoadFailureExhausts(t *testing.T) {
	c := &card{free: 20 << 30}
	ar, a, _ := newTest(t, c, 32)
	ar.opt.LoadRetry = 80 * time.Millisecond
	ar.resident = a.id
	b := ar.byID["llama/27b"]
	refused := &url.Error{Op: "Post", URL: "http://127.0.0.1:8001/models/load", Err: syscall.ECONNREFUSED}
	b.Engine.(*fakeEngine).loadErrs = []error{refused, refused, refused, refused, refused, refused, refused, refused}
	ar.byID["llama/27b"] = b

	r := do(context.Background(), ar, "27b")
	err := <-r.err
	if err == nil {
		t.Fatal("the swap succeeded with an unreachable engine")
	}
	var lf *LoadFailed
	if !errors.As(err, &lf) || lf.Err == nil {
		t.Errorf("error %v, want a *LoadFailed carrying the transport error", err)
	}
	if ar.Resident() != "" {
		t.Errorf("resident %q after a failed load, want the card idle", ar.Resident())
	}
}

func TestIntraRouterSwapUnloadsOldModel(t *testing.T) {
	c := &card{free: 20 << 30}
	swift := &fakeEngine{id: "llama/Swift-27B", model: "swift", card: c, loaded: true}
	orca := &fakeEngine{id: "llama/OrcaCyber", model: "orca", card: c}
	ar := New(Options{
		Routes: []Route{
			{ID: swift.id, Model: swift.model, Namespace: "cccccccccccc", Engine: swift},
			{ID: orca.id, Model: orca.model, Namespace: "dddddddddddd", Engine: orca},
		},
		MaxResidentStreak: 32, LoadTimeout: 30 * time.Second, VRAMMargin: 1 << 30,
		VRAMFree: c.freeBytes, PollInterval: 10 * time.Millisecond,
		Log: slog.New(slog.NewJSONHandler(quietWriter{}, nil)),
	})
	ar.resident = swift.id

	r := do(context.Background(), ar, "orca")
	if m := <-r.admitted; m != "orca" {
		t.Fatalf("admitted %s", m)
	}
	want := []string{"unload " + swift.id + " 5m0s", "load " + orca.id}
	got := c.callsSince(0)
	if len(got) != len(want) {
		t.Fatalf("card calls %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("card calls %v, want the old model unloaded before the new is loaded", got)
		}
	}
	r.release()
}

// A route whose engine multiplexes sessions admits its requests together: the
// second is admitted while the first is still in flight, no swap is paid, and
// the third waits for a release.
func TestConcurrentAdmissionUpToSlots(t *testing.T) {
	c := &card{free: 20 << 30}
	a := &fakeEngine{id: "strata/flash", model: "flash", card: c, slots: 2}
	a.loaded = true
	ar := New(Options{
		Routes: []Route{
			{ID: a.id, Model: a.model, Namespace: "aaaaaaaaaaaa", Engine: a, Slots: 2},
		},
		MaxResidentStreak: 32,
		DrainWait:         300 * time.Second,
		LoadTimeout:       30 * time.Second,
		VRAMMargin:        1 << 30,
		VRAMFree:          c.freeBytes,
		PollInterval:      10 * time.Millisecond,
		Log:               slog.New(slog.NewJSONHandler(quietWriter{}, nil)),
		InitialResident:   a.id,
	})
	if got := ar.slots[a.id]; got != 2 {
		t.Fatalf("slots %d, want 2", got)
	}
	first := do(context.Background(), ar, "flash")
	if m := admittedAt(t, first); m != "flash" {
		t.Fatalf("admitted %s", m)
	}
	second := do(context.Background(), ar, "flash")
	if m := admittedAt(t, second); m != "flash" {
		t.Fatalf("the second request was not admitted alongside the first: %s", m)
	}
	third := do(context.Background(), ar, "flash")
	awaitQueued(t, ar, 1)
	notAdmitted(t, third, "the third flash request")
	first.release()
	if m := admittedAt(t, third); m != "flash" {
		t.Fatalf("the released slot did not admit the third: %s", m)
	}
	second.release()
	third.release()
	if got := c.callsSince(0); len(got) != 0 {
		t.Errorf("card calls %v, want none: concurrent admissions swap nothing", got)
	}
}

// A route asks for more slots than its engine holds: the excess is clamped to
// what the engine multiplexes, and an engine reporting none holds one.
func TestSlotsClampToEngine(t *testing.T) {
	c := &card{free: 20 << 30}
	a := &fakeEngine{id: "strata/flash", model: "flash", card: c} // reports no slots
	a.loaded = true
	b := &fakeEngine{id: "llama/27b", model: "27b", card: c, slots: 3}
	ar := New(Options{
		Routes: []Route{
			{ID: a.id, Model: a.model, Namespace: "aaaaaaaaaaaa", Engine: a, Slots: 4},
			{ID: b.id, Model: b.model, Namespace: "bbbbbbbbbbbb", Engine: b, Slots: 2},
		},
		MaxResidentStreak: 32,
		DrainWait:         300 * time.Second,
		LoadTimeout:       30 * time.Second,
		VRAMMargin:        1 << 30,
		VRAMFree:          c.freeBytes,
		PollInterval:      10 * time.Millisecond,
		Log:               slog.New(slog.NewJSONHandler(quietWriter{}, nil)),
	})
	if got := ar.slots[a.id]; got != 1 {
		t.Errorf("an engine reporting no slots clamps %d, want 1", got)
	}
	if got := ar.slots[b.id]; got != 2 {
		t.Errorf("slots %d, want the asked 2 within the engine's 3", got)
	}
}
