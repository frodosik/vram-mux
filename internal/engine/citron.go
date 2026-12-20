package engine

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// Citron is the Ruby + Vulkan Qwen4 server. It has an explicit load/unload API
// and a slot save/restore protocol of its own.
type Citron struct {
	cl client
}

// NewCitron returns an Engine for a Citron server at o.Base, e.g.
// http://127.0.0.1:8098, for the model name o.Model.
func NewCitron(o Options) *Citron { return &Citron{cl: newClient(o)} }

// ID is the route id, e.g. "citron/Qwen4-35B-A3B".
func (c *Citron) ID() string { return c.cl.id }

// Model is the model name a client puts in its request.
func (c *Citron) Model() string { return c.cl.model }

type citronStatus struct {
	Started     int64  `json:"started"`
	Loaded      bool   `json:"loaded"`
	LiveTokens  int    `json:"live_tokens"`
	Fingerprint string `json:"fingerprint"`
}

func (c *Citron) status(ctx context.Context) (citronStatus, error) {
	var s citronStatus
	if err := c.cl.getJSON(ctx, "/v1/status", &s); err != nil {
		return citronStatus{}, err
	}
	return s, nil
}

// Status reads GET /v1/status; it never loads a model.
func (c *Citron) Status(ctx context.Context) (Status, error) {
	s, err := c.status(ctx)
	if err != nil {
		return Status{}, err
	}
	return Status{Started: s.Started, Loaded: s.Loaded, LiveTokens: s.LiveTokens}, nil
}

// Fingerprint is the 12-hex identity the server reports for its model and
// graph settings. It is available while unloaded, so the proxy can key a
// session without loading the model.
func (c *Citron) Fingerprint(ctx context.Context) (string, error) {
	s, err := c.status(ctx)
	if err != nil {
		return "", err
	}
	if s.Fingerprint == "" {
		return "", errors.New("engine: citron does not report a fingerprint")
	}
	return s.Fingerprint, nil
}

// CacheInfo has no RAM-cache counters; Citron's parked-session accounting is
// internal to the server.
func (c *Citron) CacheInfo(context.Context) (CacheInfo, error) { return CacheInfo{}, nil }

// VramFree is the shared card from sysfs; the last figure an engine reported is
// the fallback when sysfs cannot be read.
func (c *Citron) VramFree(context.Context) (int64, error) {
	if n, err := FreeVRAM(); err == nil {
		NoteFree(n)
		return n, nil
	}
	return LastFree(), nil
}

// Save writes the live conversation to name in the server's slot-save path.
func (c *Citron) Save(ctx context.Context, name string) (int, int64, error) {
	return c.slot(ctx, "save", name)
}

// Restore makes name the live conversation, replacing the graph state the
// server built on /v1/load. The file must match the loaded model, draft and
// graph configuration.
func (c *Citron) Restore(ctx context.Context, name string) (int, int64, error) {
	return c.slot(ctx, "restore", name)
}

func (c *Citron) slot(ctx context.Context, action, name string) (int, int64, error) {
	raw, err := c.cl.slotBody(ctx, "/slots/0?action="+action, map[string]string{"model": c.cl.model, "filename": name})
	if err != nil {
		return 0, 0, err
	}
	tokens, size, _ := counts(raw)
	return tokens, size, nil
}

// Load makes the model and verifier graphs resident. The server's POST
// /v1/load returns only after the GPU allocation has been made.
func (c *Citron) Load(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, c.cl.loadWindow())
	defer cancel()
	r, err := c.cl.do(ctx, http.MethodPost, "/v1/load", emptyBody)
	if err != nil {
		return err
	}
	if r.status == http.StatusOK {
		return nil
	}
	_, msg := r.refusal()
	return &SlotError{Status: r.status, Message: msg}
}

// Unload gives the VRAM back and keeps the server process alive. ?wait= is how
// long the server drains a running turn; 409 is the turn not draining.
func (c *Citron) Unload(ctx context.Context, wait time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, wait+15*time.Second)
	defer cancel()
	r, err := c.cl.do(ctx, http.MethodPost, "/v1/unload?wait="+strconv.Itoa(int(wait.Seconds())), emptyBody)
	if err != nil {
		return err
	}
	if r.status == http.StatusOK {
		return nil
	}
	_, msg := r.refusal()
	if r.status == http.StatusConflict {
		return &SlotError{Status: r.status, Message: fmt.Sprintf("%s: the turn did not drain within %s", msg, wait)}
	}
	return &SlotError{Status: r.status, Message: msg}
}

// Wake is the same explicit load; the server has no lazy-request mode.
func (c *Citron) Wake(ctx context.Context) error { return c.Load(ctx) }

// Slots reports how many sessions the server multiplexes at once: one. The slot
// save/restore protocol is single-slot (/slots/0), and a route asking for more
// is clamped to this. When the server grows per-session slots, this counts them.
func (c *Citron) Slots() int { return 1 }

// IsUnloaded reports a server saying it has no resident model.
func (c *Citron) IsUnloaded(err error) bool {
	var se *SlotError
	return errors.As(err, &se) && se.Status == http.StatusServiceUnavailable && ContainsUnloaded(se.Message)
}
