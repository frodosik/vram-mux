package proxy

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/frodosik/vram-mux/internal/strata/stratatest"
)

func TestToolGraceHints(t *testing.T) {
	if !toolResult([]byte(`{"messages":[{"role":"assistant"},{"role":"tool"}]}`)) {
		t.Fatal("missed tool result")
	}
	for _, req := range []string{`{"messages":[{"role":"tool"},{"role":"user"}]}`, `{"messages":[]}`, `{"messages":[{"role":"tool"}]`} {
		if toolResult([]byte(req)) {
			t.Errorf("unexpected hint from %q", req)
		}
	}
	const call = `{"choices":[{"finish_reason": "tool_calls"}]}`
	const done = "\r\n\r\ndata: [DONE]\r\n\r\n"
	const stream = "data: " + call + "\r\n\r\ndata: " + `{"choices":[],"usage":{}}` + done
	for i := 0; i <= len(stream); i++ {
		var tail toolTail
		tail.add([]byte(strings.Repeat("x", toolTailLimit+1) + "\n\n"))
		tail.add([]byte(stream[:i]))
		tail.add([]byte(stream[i:]))
		if !tail.requested("text/event-stream; charset=utf-8") {
			t.Fatalf("missed split finish at %d", i)
		}
	}
	for _, tc := range []struct {
		body, typ string
		want      bool
	}{
		{call, "application/json", true},
		{strings.Repeat(" ", toolTailLimit) + call, "application/json", false},
		{call, "text/plain", false},
		{"data: " + call, "text/event-stream", false},
		{"data: " + call + "\n\ndata: " + `{"choices":[{"finish_reason":"stop"}]}` + done, "text/event-stream", false},
		{"data: " + `{"choices":[{"delta":{"content":"tool_calls"}}]}` + done, "text/event-stream", false},
		{`{"choices":[{"finish_reason":"tool_calls"},{"finish_reason":"stop"}]}`, "application/json", false},
	} {
		var tail toolTail
		tail.add([]byte(tc.body))
		if tail.requested(tc.typ) != tc.want {
			t.Errorf("unexpected hint for %s payload of length %d", tc.typ, len(tc.body))
		}
	}
}

func TestToolGraceAcrossProxy(t *testing.T) {
	p, f, _, _, url, logs, _ := twoRouteEnvWith(t, envOpts{strict: true, toolGrace: time.Minute})
	f.Update(func(f *stratatest.Fake) { f.Finish = "tool_calls" })
	const first = `{"model":"flash","stream":true,"messages":[{"role":"user","content":"start"}]}`
	const tool = `{"model":"flash","stream":true,"messages":[{"role":"tool","content":"result"}]}`
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, body := range []string{first, tool} {
		if status, _ := postModelCtx(ctx, url, body); status != http.StatusOK {
			t.Fatalf("flash returned %d", status)
		}
	}
	other := make(chan int, 1)
	go func() {
		status, _ := postModelCtx(ctx, url, strings.Replace(tool, "flash", "swift", 1))
		other <- status
	}()
	for !strings.Contains(logs.String(), `"msg":"tool grace"`) {
		select {
		case <-ctx.Done():
			t.Fatal("no tool wait")
		case code := <-other:
			t.Fatalf("swapped too soon, status %d", code)
		case <-time.After(5 * time.Millisecond):
		}
	}
	if got := p.arb.Resident(); got != "strata/flash" {
		t.Fatalf("resident changed to %s", got)
	}
	f.Update(func(f *stratatest.Fake) { f.Finish = "stop" })
	if status, _ := postModelCtx(ctx, url, tool); status != http.StatusOK {
		t.Fatalf("resident follow-up failed: %d", status)
	}
	if code := <-other; code != http.StatusOK || p.arb.Resident() != "llama/swift" {
		t.Fatalf("handoff after stop failed: %d", code)
	}
}
