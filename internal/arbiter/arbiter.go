// Package arbiter owns the one GPU. It treats each (backend, model) pair as a
// distinct resident identity, keeps one route resident at a time, and gives the
// VRAM to another route only between requests: drain the running turn, save the
// session, unload, check the free VRAM, load. It never runs inside a forwarded
// request, so a swap is always paid for between requests. The admission of a
// request for the resident route can also pay for a load, but only when that
// model has disappeared from the card (the router's idle sleep, a dead engine, a
// swap refused after the unload) — a request never takes the card.
//
// The queue rule is resident-drain: requests for the route that is resident now
// are admitted ahead of a request that wants to take the card, so a 27B parent
// calling a flash-next child does not ping-pong the card between the two
// engines while flash-next still has turns queued. The drain is bounded by
// MaxResidentStreak, so a route cannot starve the card forever.
package arbiter

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/frodosik/vram-mux/internal/engine"
)

// Route is one resident identity: a backend and the model it is running.
type Route struct {
	ID        string // "llama/Swift-27B": the session namespace and the metric label
	Dialect   string // "strata" or "llama", for logs
	Model     string // the model name a client puts in its request
	Base      string // the server URL the proxy forwards to, http://127.0.0.1:8001
	APIKey    string // the bearer token this backend needs, if any
	Namespace string // the store namespace: 12 hex, sanitized from the route id
	Need      int64  // bytes of VRAM this route needs (weights + KV); 0: gate on margin only
	Engine    engine.Engine
	// Slots is how many of this route's requests may be in flight at once. 0 or
	// 1: the one-request-at-a-time rule. Above 1 the arbiter admits a route's
	// queued requests together, without a swap between them, when its engine
	// multiplexes sessions (an Engine reporting Slots() >= the figure); the
	// engine owns the per-session state, and the proxy's session cache passes
	// concurrent same-route requests through untouched. Clamped to what the
	// engine reports at New: an engine that holds one session never runs two.
	Slots int
}

// SetObservers installs the observer after construction: the cache is built over
// the arbiter, so a wire that needs both can only be made afterwards.
func (a *Arbiter) SetObservers(o Observers) {
	a.mu.Lock()
	a.opt.Observers = o
	a.mu.Unlock()
}

// Observers reports swaps to the metrics; optional.
type Observers interface {
	Swap(from, to string, seconds float64)
	SwapBlocked(reason string)
	Queue(n int, resident string)
	// Reloaded says the resident route's model was loaded from cold, so what the
	// engine held for the last conversation is gone.
	Reloaded(route string)
}

// Options configure the arbiter.
type Options struct {
	Routes []Route
	// Strict makes a request name one of the routes: a request whose model is not
	// one of them is refused with NoRoute, not answered by the resident, and a
	// control POST that names a model of another route is refused too — the rule is
	// one rule across every path. Set when --route flags were configured. The single
	// route built from --upstream is not strict: it answers every request, and the
	// proxy logs the model each request asked for so the aliasing is visible in the
	// log.
	Strict bool
	// MaxResidentStreak: admissions of the resident before a waiter may take the
	// card; <= 0: unbounded
	MaxResidentStreak int
	// ResidentGrace bridges short gaps between resident turns. A positive
	// streak cap bounds the number of gaps a competing route can wait through.
	ResidentGrace time.Duration
	// ToolGrace restricts the wait to competing tool loops. It is mutually
	// exclusive with ResidentGrace and never extends a waiter's first deadline.
	ToolGrace   time.Duration
	DrainWait   time.Duration // how long an unload waits for a running turn (Strata's ?wait=)
	LoadTimeout time.Duration // the whole swap: drain, VRAM gate, load
	// LoadRetry is how long a load that failed because the engine process was
	// not answering (connection refused, a dropped or timed-out connection) is
	// retried before the failure is reported. <= 0: min(LoadTimeout, 30s).
	LoadRetry    time.Duration
	VRAMMargin   int64 // bytes that must stay free on the card after a load
	VRAMFree     func() (int64, error)
	PollInterval time.Duration
	// InitialResident is the route that owns the card at startup. A Strata server
	// with --lazy has not loaded its model yet, so the arbiter treats it as resident
	// and loads it on that route's first admission (ensureLoaded), not as idle.
	InitialResident string
	Log             *slog.Logger
	Observers       Observers
	// SaveLive lets the cache write the resident's live conversation to its
	// session file before the card is given away. Best effort; nil: no save.
	SaveLive func(ctx context.Context, r Route)
}

// Arbiter is the lease: who holds the card, the queue of waiters, and the swap.
// It is safe for concurrent use.
type Arbiter struct {
	opt     Options
	byID    map[string]Route
	byModel map[string]Route
	slots   map[string]int // per route: how many requests may be in flight at once

	mu        sync.Mutex
	cond      *sync.Cond
	resident  string         // route id, "": the card is idle
	streak    int            // admissions of the resident since the last swap
	queued    []*waiter      // waiting requests, in arrival order
	next      int            // the next waiter token
	busy      bool           // a swap-path request is in flight: one at a time
	inFlight  map[string]int // per route: admitted requests running right now
	vramFails int

	lastTool   map[string]time.Time // last tool request per configured route
	graceUntil time.Time            // fixed by the last release, never by a new arrival
	graceWake  *time.Timer          // shared by all waiters for this deadline
}

// waiter is one queued request. The scheduler marks exactly one of them chosen
// when the slot is free; the chosen one runs its own swap, then forwards.
type waiter struct {
	route      string    // route id this request asks for
	toolReturn bool      // last message is a tool result, a scheduling hint only
	quick      bool      // this result followed a recent tool request on the same route
	toolUntil  time.Time // first competing gap, even across follow-up releases
	token      int
	chosen     bool
	err        error
}

// Routes is the route list, in the order given: the first is the initial
// resident candidate.
func (a *Arbiter) Routes() []Route { return a.opt.Routes }

// SetSaveLive installs the callback the arbiter calls to save the resident's
// live conversation before giving the card away. It is set once, at startup,
// before any request is admitted.
func (a *Arbiter) SetSaveLive(f func(ctx context.Context, r Route)) {
	a.mu.Lock()
	a.opt.SaveLive = f
	a.mu.Unlock()
}

// New returns an arbiter over opt.Routes. The first route is the initial
// resident candidate; the card is idle until the first request takes it.
func New(opt Options) *Arbiter {
	if opt.Log == nil {
		opt.Log = slog.Default()
	}
	if opt.VRAMFree == nil {
		opt.VRAMFree = engine.FreeVRAM
	}
	if opt.PollInterval <= 0 {
		opt.PollInterval = 2 * time.Second
	}
	if opt.LoadTimeout <= 0 {
		opt.LoadTimeout = 10 * time.Minute
	}
	if opt.LoadRetry <= 0 {
		opt.LoadRetry = 30 * time.Second
		if opt.LoadTimeout < opt.LoadRetry {
			opt.LoadRetry = opt.LoadTimeout
		}
	}
	if opt.DrainWait <= 0 {
		opt.DrainWait = 300 * time.Second
	}
	a := &Arbiter{opt: opt, byID: map[string]Route{}, byModel: map[string]Route{},
		slots: map[string]int{}, inFlight: map[string]int{}, lastTool: map[string]time.Time{}}
	a.cond = sync.NewCond(&a.mu)
	for _, r := range opt.Routes {
		a.byID[r.ID] = r
		a.byModel[r.Model] = r
		a.slots[r.ID] = a.effectiveSlots(r)
	}
	if _, ok := a.byID[opt.InitialResident]; ok {
		a.resident = opt.InitialResident
	}
	return a
}

// multiplexer is the engine-side half of Route.Slots: an engine that holds
// several sessions at once reports how many. An engine without the method holds
// one, and a route asking for more is clamped to one.
type multiplexer interface{ Slots() int }

// effectiveSlots is the concurrency a route really gets: the smaller of what the
// route asks and what its engine multiplexes, never below one. A route that asks
// for more than its engine holds is clamped, and says so: the figure is a
// configuration, and a silent clamp would hide a wrong one.
func (a *Arbiter) effectiveSlots(r Route) int {
	want := r.Slots
	if want < 1 {
		return 1
	}
	have := 1
	if m, ok := r.Engine.(multiplexer); ok {
		if n := m.Slots(); n > have {
			have = n
		}
	}
	if want > have {
		a.log().Warn("route slots clamped to what the engine holds",
			"route", r.ID, "asked", want, "held", have)
		return have
	}
	return want
}

// RouteOf resolves the route a control call belongs to: the resident, and the first
// route when the card is idle. Control calls (/slots, /props, /load, a raw prompt)
// carry no model, and a per-model endpoint on an idle router loads that model, so
// this is the only routing a control call gets. Generation requests name a model and
// go through Acquire, which refuses a model it does not serve when Strict is set.
func (a *Arbiter) RouteOf(model string) Route {
	a.mu.Lock()
	defer a.mu.Unlock()
	if r, ok := a.byModel[model]; ok {
		return r
	}
	if a.resident != "" {
		return a.byID[a.resident]
	}
	for _, r := range a.opt.Routes {
		return r
	}
	return Route{}
}

// Resident is the route holding the card now, "" when idle.
func (a *Arbiter) Resident() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.resident
}

// Serves reports whether model is one of the arbiter's routes. It is the strict
// rule's source, and load-bearing on the one path Acquire does not cover: a control
// POST that names a model is answered 404 when this arbiter does not serve it, and
// 404 again when its route is not the resident. The rule has to be readable where
// the request is forwarded, not only inside Acquire.
func (a *Arbiter) Serves(model string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, ok := a.byModel[model]
	return ok
}

// Strict reports that a request has to name one of the arbiter's routes. It is set
// when the routes came from --route flags. Load-bearing: the rule is read in two
// places — Acquire for a generation request, and the proxy's control path for a
// POST that names a model — and both read this one source.
func (a *Arbiter) Strict() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.opt.Strict
}

// Acquire makes model's route the resident, waiting behind the resident's queued
// requests, and returns the route with the release that gives the slot back.
// Resident turns may share slots. A route change waits for all of them to
// finish and the chosen request runs its own swap.
func (a *Arbiter) Acquire(ctx context.Context, model string) (Route, func(), error) {
	r, release, err := a.AcquireTurn(ctx, model, false)
	if err != nil {
		return Route{}, nil, err
	}
	return r, func() { release(false) }, nil
}

// ToolGraceEnabled lets the proxy skip tool detection on the default path.
func (a *Arbiter) ToolGraceEnabled() bool {
	return a.opt.ToolGrace > 0 && a.opt.MaxResidentStreak > 0 && len(a.byID) > 1
}

// AcquireTurn is Acquire with two scheduling hints. A tool result may wait
// briefly for a competing tool loop. Pass true on release only for a complete
// reply requesting another tool. Neither hint changes the route or authority.
func (a *Arbiter) AcquireTurn(ctx context.Context, model string, toolReturn bool) (Route, func(bool), error) {
	// Count the tool gap before taking mu. A competing swap can hold it
	// throughout a long load, even if the tool finished immediately.
	var arrived time.Time
	if toolReturn && a.ToolGraceEnabled() {
		arrived = time.Now()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	r, ok := a.byModel[model]
	if !ok {
		if a.opt.Strict {
			// The arbiter serves exactly the models it was given. A request naming
			// a model that is not one of them, or naming none, is refused: answering
			// it with the route that happens to hold the card gives the client a
			// different model under the label it asked for, and its token counts,
			// session files and the harness's model name all inherit the lie.
			return Route{}, nil, &NoRoute{Model: model}
		}
		// Single-route mode: the one route answers every request, whatever the body
		// names. The proxy logs the requested model, so the aliasing is visible.
		switch {
		case a.resident != "":
			r = a.byID[a.resident]
		case len(a.opt.Routes) > 0:
			r = a.opt.Routes[0]
		default:
			return Route{}, nil, &NoRoute{Model: model}
		}
	}
	w := &waiter{route: r.ID, token: a.next, toolReturn: toolReturn}
	if last, ok := a.lastTool[r.ID]; ok && !arrived.IsZero() {
		gap := arrived.Sub(last)
		w.quick = gap >= 0 && gap < a.opt.ToolGrace
		a.log().Debug("tool return", "route", r.ID, "gap_ms", gap.Milliseconds(), "quick", w.quick)
	}
	a.next++
	a.queued = append(a.queued, w)
	a.observe()
	// A waiter parked in cond.Wait has to hear about its own request ending.
	go func() {
		<-ctx.Done()
		a.mu.Lock()
		a.cond.Broadcast()
		a.mu.Unlock()
	}()
	for {
		if ctx.Err() != nil {
			// A pick may have marked this waiter chosen and the card busy before
			// the client disappeared. Leaving busy set wedges every other waiter.
			if w.chosen {
				w.chosen = false
				a.busy = false
			}
			a.unqueue(w)
			a.observe()
			a.cond.Broadcast()
			return Route{}, nil, ctx.Err()
		}
		// A resident route with spare capacity admits its queued requests
		// together: no swap is paid and the card is not marked busy, the engine
		// multiplexes the sessions. The streak cap still applies, so a resident
		// stream cannot starve a route that wants the card, and a running
		// pick-path request blocks the branch: it may carry a swap, which would
		// unload under the concurrent sessions.
		if !a.busy && a.slots[w.route] > 1 && w.route == a.resident &&
			a.inFlight[w.route] < a.slots[w.route] &&
			(a.opt.MaxResidentStreak <= 0 || a.streak < a.opt.MaxResidentStreak) {
			a.unqueue(w)
			a.inFlight[w.route]++
			a.streak++
			a.observe()
			a.cond.Broadcast()
			if w.err = a.ensureLoaded(ctx, r); w.err != nil {
				a.inFlight[w.route]--
				a.observe()
				a.cond.Broadcast()
				return Route{}, nil, w.err
			}
			return r, func(toolCall bool) { a.release(w, false, toolCall) }, nil
		}
		if !a.busy {
			a.pick()
		}
		if w.chosen {
			if a.resident != r.ID {
				w.err = a.swap(ctx, r)
				if w.err != nil {
					// The slot is given back: the next waiter is picked.
					a.unqueue(w)
					a.busy = false
					a.observe()
					a.cond.Broadcast()
					return Route{}, nil, w.err
				}
			} else if w.err = a.ensureLoaded(ctx, r); w.err != nil {
				a.unqueue(w)
				a.busy = false
				a.observe()
				a.cond.Broadcast()
				return Route{}, nil, w.err
			}
			break
		}
		a.cond.Wait()
	}
	a.unqueue(w)
	a.busy = true
	a.inFlight[w.route]++
	if a.resident == r.ID {
		a.streak++
	}
	a.observe()
	return r, func(toolCall bool) { a.release(w, true, toolCall) }, nil
}

func (a *Arbiter) release(w *waiter, exclusive, toolCall bool) {
	route := w.route
	a.mu.Lock()
	defer a.mu.Unlock()
	if exclusive {
		a.busy = false
	}
	a.inFlight[route]--
	if a.inFlight[route] == 0 && a.opt.MaxResidentStreak > 0 {
		a.graceUntil = time.Time{}
		switch {
		case a.ToolGraceEnabled():
			delete(a.lastTool, route)
			if toolCall {
				now := time.Now()
				a.lastTool[route] = now
				if w.quick {
					a.graceUntil = now.Add(a.opt.ToolGrace)
				}
			}
		case a.opt.ResidentGrace > 0:
			a.graceUntil = time.Now().Add(a.opt.ResidentGrace)
		}
	}
	a.cond.Broadcast()
}

// holdResident runs under mu only when another route could take the card.
// No timer runs on an idle queue. An old callback racing Stop can only ask
// the picker to recheck the current deadline.
func (a *Arbiter) holdResident() bool {
	if a.graceUntil.IsZero() {
		return false
	}
	until := a.graceUntil
	if a.ToolGraceEnabled() {
		// A new conversation or an unknown request cancels the extra
		// delay for the entire queue. Keep FIFO across competing routes.
		for _, w := range a.queued {
			if w.route == a.resident {
				continue
			}
			if !w.toolReturn {
				return false
			}
			if w.toolUntil.IsZero() {
				w.toolUntil = a.graceUntil
			}
			if w.toolUntil.Before(until) {
				until = w.toolUntil
			}
		}
	}
	left := time.Until(until)
	if left <= 0 {
		return false
	}
	if a.graceWake == nil {
		if a.ToolGraceEnabled() {
			a.log().Info("tool grace", "route", a.resident, "remaining_ms", left.Milliseconds())
		}
		a.graceWake = time.AfterFunc(left, func() {
			a.mu.Lock()
			a.cond.Broadcast()
			a.mu.Unlock()
		})
	}
	return true
}

// pick marks the waiter that runs next. The resident's queued turns go first, so
// the card does not oscillate; once the resident's streak reaches the cap, the
// first waiter that wants another route is chosen, so a route cannot starve. A
// route at its slot count is skipped: its waiters stay for a release. With one
// slot per route the capacity check never fires while busy blocks a second pick,
// so the one-at-a-time rule is unchanged. Call with mu held and the slot free.
func (a *Arbiter) pick() *waiter {
	if len(a.queued) == 0 {
		return nil
	}
	capped := a.opt.MaxResidentStreak > 0 && a.streak >= a.opt.MaxResidentStreak
	room := func(w *waiter) bool { return a.inFlight[w.route] < a.slots[w.route] }
	choose := func(w *waiter) *waiter {
		// Claim the slot here: the chosen request has not taken it yet, and a second
		// pick must not mark another waiter in the same moment.
		w.chosen = true
		a.busy = true
		// Wake everyone: the picker is often not the winner (an early waiter runs the
		// scheduler and goes back to sleep), so the chosen request has to be woken
		// too, or it parks in cond.Wait forever.
		a.cond.Broadcast()
		return w
	}
	if a.resident != "" && !capped {
		for _, w := range a.queued {
			if w.route == a.resident && room(w) {
				return choose(w)
			}
		}
	}
	// The resident has nothing eligible, the card is idle, or the streak is
	// capped: the first waiter that wants another route, as before.
	for _, w := range a.queued {
		if w.route != a.resident && room(w) {
			// Multiplexed turns do not set busy. Never save or unload
			// underneath them, even when the streak cap has been reached.
			if a.inFlight[a.resident] > 0 || (!capped && a.holdResident()) {
				return nil
			}
			a.graceUntil = time.Time{}
			return choose(w)
		}
	}
	if capped && a.resident != "" {
		// The cap gives another route priority, but it must not block the
		// resident when no other route is waiting: a one-route workload wedged
		// at exactly MaxResidentStreak admissions with every waiter parked in
		// cond.Wait, and stayed wedged until a request for another route arrived
		// or the arbiter restarted.
		for _, w := range a.queued {
			if w.route == a.resident && room(w) {
				return choose(w)
			}
		}
	}
	return nil
}

// ensureLoaded loads the resident route's model when the engine says it is not
// loaded: the router's idle sleep, a dead engine, or a swap that was refused
// after the unload, all leave the arbiter's resident route with nothing to
// answer. Only a positive "not loaded" answer counts: a status read that fails
// (a 3 s timeout, a router blip, a non-200) is not evidence the model is gone,
// and loading on that evidence would clear a live conversation that is there.
// One LoadTimeout covers the gate and the load together, as the option says.
func (a *Arbiter) ensureLoaded(ctx context.Context, r Route) error {
	st, err := r.Engine.Status(ctx)
	if err != nil {
		return nil
	}
	if st.Loaded {
		return nil
	}
	window, cancel := context.WithTimeout(ctx, a.opt.LoadTimeout)
	defer cancel()
	if err := a.waitForVRAM(window, r); err != nil {
		a.blocked("vram")
		a.log().Warn("not enough VRAM free to reload", "route", r.ID, "need", r.Need, "margin", a.opt.VRAMMargin, "err", err)
		return err
	}
	if err := a.loadWithRetry(window, r); err != nil {
		a.blocked("reload")
		// Fail open: an engine that cannot load answers its own reason, and that is
		// the client's best answer. The admission is not refused on a failed load,
		// and the route's stale live/ram beliefs are dropped by finish when the
		// engine's 5xx reaches the client. Reloaded fires only on a load that
		// succeeded: a failed load did not replace any conversation.
		a.log().Warn("reload refused; the request goes to the engine", "route", r.ID, "err", err)
		return nil
	}
	if a.opt.Observers != nil {
		a.opt.Observers.Reloaded(r.ID)
	}
	a.log().Info("resident model reloaded", "route", r.ID)
	return nil
}

// swap gives the card to to. The order is fixed: save what the resident holds,
// drain and unload it, check the free VRAM, then load. Nothing is polled on a
// model the arbiter does not own.
//
// The swap owns the card transition: once it has unloaded the old route it uses
// a context detached from the client's cancellation, so a client that walks away
// cannot abort a load that the engine will finish anyway and leave the arbiter
// believing the card is idle while the new model holds it. Before the VRAM gate
// it reconciles the card: an engine that already holds a loaded route is adopted
// (or unloaded when another route was requested). That closes both the
// post-restart "resident is empty while a model is loaded" state and a load that
// the engine completed after its request was canceled.
func (a *Arbiter) swap(ctx context.Context, to Route) error {
	from := a.resident
	if from == to.ID {
		return nil
	}
	opCtx := context.WithoutCancel(ctx)
	t0 := time.Now()
	if from == "" {
		if id := a.findLoaded(opCtx); id != "" {
			if id == to.ID {
				a.adopt("", to.ID, t0)
				return nil
			}
			a.resident = id
			a.streak = 0
			a.observe()
			a.log().Warn("resident reconciled", "route", id)
			from = id
		}
	}
	if from != "" {
		cur := a.byID[from]
		if a.opt.SaveLive != nil {
			a.opt.SaveLive(opCtx, cur)
		}
		if err := cur.Engine.Unload(opCtx, a.opt.DrainWait); err != nil {
			a.blocked("unload")
			a.log().Warn("yield refused", "route", cur.ID, "err", err)
			return err
		}
		// The unload succeeded, so the card is free now. Saying otherwise is the
		// stale-resident bug: after a failed load the next request tried to unload
		// an engine that held nothing, and the client was told "GPU busy" while the
		// card was empty. Idle is the truthful state.
		a.resident = ""
		a.streak = 0
		a.observe()
	}
	if err := a.waitForVRAM(opCtx, to); err != nil {
		a.blocked("vram")
		a.log().Warn("not enough VRAM free to load", "route", to.ID, "need", to.Need, "margin", a.opt.VRAMMargin, "err", err)
		return err
	}
	if err := a.loadWithRetry(opCtx, to); err != nil {
		// A load that returned an error may still have left the model resident
		// (the router keeps starting its child after a cancellation or timeout).
		// Keep the truth rather than leaving an ownerless model on the card.
		if a.routeLoaded(opCtx, to) {
			a.adopt(from, to.ID, t0)
			return nil
		}
		a.blocked("load")
		a.log().Warn("load refused", "route", to.ID, "err", err)
		return &LoadFailed{Route: to.ID, Model: to.Model, Err: err}
	}
	a.resident = to.ID
	a.streak = 0
	d := time.Since(t0)
	a.log().Info("swap", "from", from, "to", to.ID, "ms", d.Milliseconds())
	if a.opt.Observers != nil {
		a.opt.Observers.Swap(from, to.ID, d.Seconds())
	}
	return nil
}

// findLoaded returns the first route whose engine reports its model loaded or
// sleeping. It is only used to reconcile an arbiter that believes the card is
// idle; each probe has a short bound so a dead or hung engine cannot delay the
// others.
func (a *Arbiter) findLoaded(ctx context.Context) string {
	for _, r := range a.opt.Routes {
		if a.routeLoaded(ctx, r) {
			return r.ID
		}
	}
	return ""
}

// routeLoaded reports whether r's engine already holds its model. A status read
// that fails is not evidence either way.
func (a *Arbiter) routeLoaded(ctx context.Context, r Route) bool {
	if r.Engine == nil {
		return false
	}
	sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	st, err := r.Engine.Status(sctx)
	if err != nil {
		return false
	}
	return st.Loaded || st.Sleeping
}

// adopt records a route already holding the card without loading or unloading
// it. A real transition from a known route still notifies the observers so the
// cache drops that route's live conversation.
func (a *Arbiter) adopt(from, to string, t0 time.Time) {
	a.resident = to
	a.streak = 0
	a.observe()
	d := time.Since(t0)
	a.log().Info("resident adopted", "from", from, "to", to, "ms", d.Milliseconds())
	if from != "" && from != to && a.opt.Observers != nil {
		a.opt.Observers.Swap(from, to, d.Seconds())
	}
}

// loadWithRetry loads a route's model, retrying a transient engine-unreachable
// failure (connection refused, a dropped connection) until LoadRetry expires.
// It exists because a router or child server that is still starting answers
// /models/load with a dial error, and surfacing that as "GPU busy" made the
// harness give up while the engine came up moments later. A refusal the engine
// itself answered (bad args, no VRAM, a failed instance) is returned at once.
func (a *Arbiter) loadWithRetry(ctx context.Context, r Route) error {
	deadline := time.Now().Add(a.opt.LoadRetry)
	delay := 100 * time.Millisecond
	if quarter := a.opt.LoadRetry / 4; quarter < delay {
		delay = quarter
	}
	if delay < time.Millisecond {
		delay = time.Millisecond
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := r.Engine.Load(ctx)
		if err == nil {
			return nil
		}
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if !engine.IsTransient(err) || !time.Now().Before(deadline) {
			return err
		}
		wait := delay
		if left := time.Until(deadline); wait > left {
			wait = left
		}
		a.log().Warn("load failed; retrying", "route", r.ID, "err", err, "in", wait.String())
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if !time.Now().Before(deadline) {
			return err
		}
		if delay < time.Second {
			delay *= 2
		}
	}
}

// waitForVRAM gates on the card: bytes free must cover the route's need plus the
// margin. A card whose figure cannot be read three times in a row is trusted to
// the operator, so an unreadable sysfs does not wedge the queue.
func (a *Arbiter) waitForVRAM(ctx context.Context, to Route) error {
	need := to.Need + a.opt.VRAMMargin
	if need <= 0 {
		return nil
	}
	deadline := time.Now().Add(a.opt.LoadTimeout)
	for {
		free, err := a.opt.VRAMFree()
		switch {
		case err == nil && free >= need:
			a.vramFails = 0
			return nil
		case err != nil:
			a.vramFails++
			if a.vramFails >= 3 {
				a.log().Warn("free VRAM unreadable; loading on the operator's word", "err", err)
				return nil
			}
		}
		left := time.Until(deadline)
		if left <= 0 {
			return context.DeadlineExceeded
		}
		if left < a.opt.PollInterval {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			time.Sleep(left)
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(a.opt.PollInterval):
		}
	}
}

// unqueue drops one waiter; mu held. A request that gave up, or a swap that was
// refused, leaves no phantom behind: the queue is the order the next pick sees.
func (a *Arbiter) unqueue(w *waiter) {
	for i, q := range a.queued {
		if q == w {
			a.queued = append(a.queued[:i], a.queued[i+1:]...)
			if a.graceWake != nil {
				a.graceWake.Stop()
				a.graceWake = nil
			}
			return
		}
	}
}

func (a *Arbiter) blocked(reason string) {
	if a.opt.Observers != nil {
		a.opt.Observers.SwapBlocked(reason)
	}
}

func (a *Arbiter) observe() {
	if a.opt.Observers != nil {
		a.opt.Observers.Queue(len(a.queued), a.resident)
	}
}

func (a *Arbiter) log() *slog.Logger { return a.opt.Log }

// LoadFailed is a swap that unloaded the old route and then could not load the
// new one. The card is free (resident is ""), so this is not "the GPU is busy";
// the proxy uses the type to say what actually failed.
type LoadFailed struct {
	Route string
	Model string
	Err   error
}

func (e *LoadFailed) Error() string {
	if e.Err == nil {
		return "engine " + e.Route + " could not load model " + e.Model
	}
	return "engine " + e.Route + " could not load model " + e.Model + ": " + e.Err.Error()
}

func (e *LoadFailed) Unwrap() error { return e.Err }

// NoRoute is a model this arbiter does not serve. The proxy answers it with 404.
type NoRoute struct{ Model string }

func (e *NoRoute) Error() string {
	if e.Model == "" {
		return "the request names no model"
	}
	return "model " + e.Model + " is not served by this arbiter"
}

// NotResident is a model this arbiter serves on a route that does not hold the
// card. Naming it is the aliasing strict mode exists to catch: answered by the
// resident, the client gets a model the card does not hold; answered by its own
// route, that model is loaded on an idle card with no yield save of the
// conversation the card holds. The proxy answers 404 and touches no engine.
type NotResident struct{ Model, ResidentModel string }

func (e *NotResident) Error() string {
	if e.ResidentModel == "" {
		return "the card is idle, so model " + e.Model + " has no resident route"
	}
	return "model " + e.Model + " is not the resident; " + e.ResidentModel + " holds the card"
}
