package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/config"
)

func TestServerStorageConcurrency(t *testing.T) {
	rt := config.Runtime{Storage: config.StorageRuntime{MaxConcurrentUploads: 64}}
	for limit, want := range map[int]int{0: 32, 8: 8, 512: 256} {
		rt.Eviction.MaxConcurrentRestores = limit
		cfg := storeConfig(config.Config{}, rt, durable.Peer{})
		if cfg.MaxConcurrentUploads != 64 || cfg.MaxConcurrentRestores != want {
			t.Fatalf("restore limit %d: got %d uploads, %d restores", limit, cfg.MaxConcurrentUploads, cfg.MaxConcurrentRestores)
		}
	}
}

func TestApplyWriteBehind(t *testing.T) {
	reg := counter()
	if err := applyWriteBehind(reg, ""); err != nil {
		t.Fatalf("empty policy: %v", err)
	}
	if err := applyWriteBehind(reg, `{"counter":"250ms"}`); err != nil {
		t.Fatalf("valid policy: %v", err)
	}
	if reg["counter"].WriteBehindWindow != 250*time.Millisecond {
		t.Fatalf("WriteBehindWindow = %v, want 250ms", reg["counter"].WriteBehindWindow)
	}
	for _, bad := range []string{
		`not-json`,
		`{"missing":"100ms"}`,
		`{"counter":"-5ms"}`,
		`{"counter":"bad"}`,
	} {
		if err := applyWriteBehind(counter(), bad); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestBuildHealthAndPublicMux(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	ready := true
	hmux := buildHealthMux(ctx, func() bool { return ready }, true)

	rec := httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("ready=true status = %d, want 200", rec.Code)
	}

	ready = false
	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("ready=false status = %d, want 503", rec.Code)
	}

	ready = true
	cancel()
	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("canceled ctx status = %d, want 503", rec.Code)
	}

	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rec.Code)
	}

	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/debug/pprof/ status = %d, want 200", rec.Code)
	}

	pmux := buildPublicMux(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	rec = httptest.NewRecorder()
	pmux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/actors/counter/a/get", nil))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("public fallback status = %d, want 202", rec.Code)
	}
}
