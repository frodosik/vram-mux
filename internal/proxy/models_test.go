package proxy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/frodosik/vram-mux/internal/arbiter"
)

func TestServeModelsListsEveryRoute(t *testing.T) {
	arb := arbiter.New(arbiter.Options{Routes: []arbiter.Route{
		{ID: "llama/one", Model: "model-one"},
		{ID: "citron/two", Model: "model-two"},
		{ID: "llama/dup", Model: "model-one"},
	}})
	p := &Proxy{arb: arb, models: map[string]string{"llama/one": "model-one", "citron/two": "model-two"}}
	rec := httptest.NewRecorder()
	if !p.serveModels(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil)) {
		t.Fatal("serveModels did not claim /v1/models")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body %s", rec.Code, rec.Body.String())
	}
	var got struct {
		Object string `json:"object"`
		Data   []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Object != "list" || len(got.Data) != 2 || got.Data[0].ID != "model-one" || got.Data[1].ID != "model-two" {
		t.Fatalf("answer = %+v", got)
	}

	rec = httptest.NewRecorder()
	if !p.serveModels(rec, httptest.NewRequest(http.MethodGet, "/v1/models/model-two", nil)) {
		t.Fatal("serveModels did not claim /v1/models/<id>")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("single model status = %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	if !p.serveModels(rec, httptest.NewRequest(http.MethodGet, "/v1/models/ghost", nil)) {
		t.Fatal("serveModels did not claim unknown model path")
	}
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown model status = %d", rec.Code)
	}
}
