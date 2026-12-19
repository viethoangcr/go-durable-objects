package r2

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestNewAndR2Semantics(t *testing.T) {
	if _, err := New("http://example.com", "bucket", "v1/", "ak", "sk"); err == nil {
		t.Fatal("expected non-loopback HTTP endpoint to be rejected")
	}
	if _, err := New("https://r2.example?q=1", "bucket", "v1/", "ak", "sk"); err == nil {
		t.Fatal("expected endpoint with query to be rejected")
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.Header.Get("Expect") != "" ||
			!strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			t.Errorf("unexpected signed PUT: %v", r.Header)
		}
		w.WriteHeader(http.StatusConflict)
	}))
	defer server.Close()

	c, err := New(server.URL, "bucket", "v1/", "access", "secret")
	if err != nil {
		t.Fatal(err)
	}
	if got := c.ContentionPause(); got != 100*time.Millisecond {
		t.Fatalf("ContentionPause = %v, want 100ms", got)
	}
	// R2-specific: bare 409 without ConditionalRequestConflict must settle via ErrOutcomeUnknown.
	if _, ok, err := c.PutIfMatch(t.Context(), "test.ltx", []byte("x"), `"old"`); ok || !errors.Is(err, store.ErrOutcomeUnknown) {
		t.Fatalf("bare 409 = (%v, %v), want ErrOutcomeUnknown", ok, err)
	}
}
