package s3store

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestS3ConditionalAndErrors(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
		if r.Method == http.MethodGet {
			if strings.Contains(r.URL.Path, "denied") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code></Error>`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
			return
		}
		switch attempts.Add(1) {
		case 1:
			w.WriteHeader(http.StatusPreconditionFailed)
		case 2:
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`<Error><Code>ConditionalRequestConflict</Code></Error>`))
		case 3:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
		case 4:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchBucket</Code></Error>`))
		default:
			w.Header().Set("ETag", `"v2"`)
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	c, err := New(Config{
		Endpoint:        srv.URL,
		Region:          "us-east-1",
		Bucket:          "b",
		Prefix:          "v1/",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	if _, _, err := c.Get(ctx, "denied"); err == nil || errors.Is(err, store.ErrNotFound) {
		t.Fatalf("403 must never be treated as ErrNotFound: %v", err)
	}
	if _, _, err := c.Get(ctx, "missing"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if _, ok, err := c.PutIfMatch(ctx, "k", []byte("a"), `"v1"`); ok || err != nil {
		t.Fatalf("412: ok=%v err=%v", ok, err)
	}
	if _, ok, err := c.PutIfMatch(ctx, "k", []byte("a"), `"v1"`); ok || err != nil {
		t.Fatalf("409 ConditionalRequestConflict: ok=%v err=%v", ok, err)
	}
	if _, ok, err := c.PutIfMatch(ctx, "k", []byte("a"), `"v1"`); ok || err != nil {
		t.Fatalf("guarded 404 NoSuchKey: ok=%v err=%v", ok, err)
	}
	if _, ok, err := c.PutIfMatch(ctx, "k", []byte("a"), `"v1"`); ok || err == nil {
		t.Fatalf("guarded 404 NoSuchBucket must fail loudly: ok=%v err=%v", ok, err)
	}
	v, ok, err := c.PutIfMatch(ctx, "k", []byte("a"), `"v1"`)
	if err != nil || !ok || v != `"v2"` {
		t.Fatalf("success: v=%q ok=%v err=%v", v, ok, err)
	}
	if _, seen := c.ClockSkew(); !seen {
		t.Fatal("expected passive HTTP Date clock skew observation")
	}
}
