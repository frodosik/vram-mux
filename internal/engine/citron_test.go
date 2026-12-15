package engine

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// The adapter must keep satisfying the interface the arbiter uses.
var _ Engine = (*Citron)(nil)

type citronMock struct {
	mu           sync.Mutex
	loaded       bool
	status       int
	loadStatus   int
	unloadStatus int
	paths        []string
}

func (m *citronMock) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.paths = append(m.paths, r.Method+" "+r.URL.RequestURI())
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/v1/status":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"started": 123, "loaded": m.loaded, "live_tokens": 456, "fingerprint": "abcdef012345",
		})
	case "/v1/load":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if m.loadStatus != 0 {
			w.WriteHeader(m.loadStatus)
			_, _ = io.WriteString(w, `{"error":{"message":"no VRAM"}}`)
			return
		}
		m.loaded = true
		_, _ = io.WriteString(w, `{"status":"loaded","loaded":true}`)
	case "/v1/unload":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if m.unloadStatus != 0 {
			w.WriteHeader(m.unloadStatus)
			_, _ = io.WriteString(w, `{"error":{"message":"a turn is running"}}`)
			return
		}
		m.loaded = false
		_, _ = io.WriteString(w, `{"status":"unloaded","loaded":false}`)
	case "/slots/0":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		action := r.URL.Query().Get("action")
		var body struct{ Model, Filename string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Model != "qwen4-citron" || body.Filename == "" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":{"message":"bad slot request"}}`)
			return
		}
		if action == "save" {
			_, _ = io.WriteString(w, `{"n_saved":7,"n_written":123}`)
		} else {
			_, _ = io.WriteString(w, `{"n_restored":5,"n_read":77}`)
		}
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func newCitronTest(t *testing.T, m *citronMock) *Citron {
	t.Helper()
	srv := httptest.NewServer(m)
	t.Cleanup(srv.Close)
	return NewCitron(Options{ID: "citron/Qwen4", Model: "qwen4-citron", Base: srv.URL})
}

func TestCitronStatusAndFingerprint(t *testing.T) {
	m := &citronMock{loaded: true}
	e := newCitronTest(t, m)
	st, err := e.Status(context.Background())
	if err != nil || !st.Loaded || st.Started != 123 || st.LiveTokens != 456 {
		t.Fatalf("Status = %+v, %v", st, err)
	}
	fp, err := e.Fingerprint(context.Background())
	if err != nil || fp != "abcdef012345" {
		t.Fatalf("Fingerprint = %q, %v", fp, err)
	}
	if _, ok := any(e).(interface{ Sessionless() bool }); ok {
		t.Fatal("a Citron engine with slot support must not be sessionless")
	}
}

func TestCitronLoadUnload(t *testing.T) {
	m := &citronMock{}
	e := newCitronTest(t, m)
	if err := e.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := e.Unload(context.Background(), 7*time.Second); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	paths := strings.Join(m.paths, "\n")
	m.mu.Unlock()
	if !strings.Contains(paths, "POST /v1/load") || !strings.Contains(paths, "POST /v1/unload?wait=7") {
		t.Fatalf("requests = %q", paths)
	}
}

func TestCitronSaveRestore(t *testing.T) {
	m := &citronMock{}
	e := newCitronTest(t, m)
	n, size, err := e.Save(context.Background(), "dc-test.session")
	if err != nil || n != 7 || size != 123 {
		t.Fatalf("Save = %d,%d,%v", n, size, err)
	}
	n, size, err = e.Restore(context.Background(), "dc-test.session")
	if err != nil || n != 5 || size != 77 {
		t.Fatalf("Restore = %d,%d,%v", n, size, err)
	}
	m.mu.Lock()
	paths := strings.Join(m.paths, "\n")
	m.mu.Unlock()
	if !strings.Contains(paths, "POST /slots/0?action=save") || !strings.Contains(paths, "POST /slots/0?action=restore") {
		t.Fatalf("requests = %q", paths)
	}
}

func TestCitronLoadRefusal(t *testing.T) {
	m := &citronMock{loadStatus: http.StatusInternalServerError}
	e := newCitronTest(t, m)
	err := e.Load(context.Background())
	if err == nil || !strings.Contains(err.Error(), "no VRAM") {
		t.Fatalf("Load error = %v", err)
	}
}
