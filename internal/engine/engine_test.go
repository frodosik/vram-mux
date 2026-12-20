package engine

import (
	"context"
	"errors"
	"io"
	"net/url"
	"syscall"
	"testing"
)

func TestIsTransient(t *testing.T) {
	refused := &url.Error{Op: "Post", URL: "http://127.0.0.1:8001/models/load", Err: syscall.ECONNREFUSED}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"connection refused", refused, true},
		{"dropped response", io.ErrUnexpectedEOF, true},
		{"bad URL", &url.Error{Op: "Post", URL: "http://[", Err: errors.New("invalid URL")}, false},
		{"engine refusal", &SlotError{Status: 503, Message: "GPU busy"}, false},
		{"context canceled", context.Canceled, false},
		{"context deadline", &url.Error{Op: "Post", URL: "http://127.0.0.1:8001/models/load", Err: context.DeadlineExceeded}, false},
		{"plain error", errors.New("engine: model failed to start"), false},
		{"nil", nil, false},
	}
	for _, c := range cases {
		if got := IsTransient(c.err); got != c.want {
			t.Errorf("%s: IsTransient = %v, want %v", c.name, got, c.want)
		}
	}
}
