package s3api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestClientConditionalWalkDeleteAndSkew(t *testing.T) {
	var (
		mu      sync.Mutex
		objects = map[string]struct {
			body []byte
			etag string
		}{}
		seq int
	)

	serverDate := time.Now().UTC().Add(-2 * time.Second).Truncate(time.Second)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Date", serverDate.Format(http.TimeFormat))
		key := strings.TrimPrefix(r.URL.Path, "/bkt/")
		mu.Lock()
		defer mu.Unlock()

		switch r.Method {
		case http.MethodPut:
			if key == "pref/ambiguous409" {
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `<Error><Code>InternalConflict</Code></Error>`)
				return
			}
			if key == "pref/nobucket" {
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `<Error><Code>NoSuchBucket</Code></Error>`)
				return
			}
			if key == "pref/server503" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if key == "pref/badetag" {
				w.Header().Set("ETag", "unquoted")
				w.WriteHeader(http.StatusOK)
				return
			}
			body, _ := io.ReadAll(r.Body)
			_, exists := objects[key]
			if r.Header.Get("If-None-Match") == "*" && exists {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			if want := r.Header.Get("If-Match"); want != "" {
				if !exists {
					w.WriteHeader(http.StatusNotFound)
					_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code></Error>`)
					return
				}
				if objects[key].etag != want {
					w.WriteHeader(http.StatusConflict)
					_, _ = io.WriteString(w, `<Error><Code>ConditionalRequestConflict</Code></Error>`)
					return
				}
			}
			seq++
			etag := fmt.Sprintf(`"e%d"`, seq)
			objects[key] = struct {
				body []byte
				etag string
			}{body: body, etag: etag}
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)

		case http.MethodGet:
			if key == "pref/denied" {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `<Error><Code>AccessDenied</Code></Error>`)
				return
			}
			if r.URL.Query().Get("list-type") == "2" {
				prefix := r.URL.Query().Get("prefix")
				token := r.URL.Query().Get("continuation-token")
				w.Header().Set("Content-Type", "application/xml")
				if token == "" {
					_, _ = fmt.Fprintf(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>p2</NextContinuationToken><Contents><Key>%sa</Key><Size>1</Size><LastModified>2026-01-01T00:00:00Z</LastModified></Contents></ListBucketResult>`, prefix)
					return
				}
				_, _ = fmt.Fprintf(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>%sb</Key><Size>2</Size><LastModified>2026-01-01T00:00:00Z</LastModified></Contents></ListBucketResult>`, prefix)
				return
			}
			obj, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code></Error>`)
				return
			}
			w.Header().Set("ETag", obj.etag)
			_, _ = w.Write(obj.body)

		case http.MethodDelete:
			delete(objects, key)
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	c := New(Options{
		Provider:            "TestS3",
		Endpoint:            srv.URL,
		Region:              "us-east-1",
		Bucket:              "bkt",
		Prefix:              "pref/",
		AccessKeyID:         "k",
		SecretAccessKey:     "s",
		UsePathStyle:        true,
		ContentionPause:     75 * time.Millisecond,
		AllowPutMatch404:    true,
		Ambiguous409Unknown: true,
	})
	ctx := context.Background()

	if _, seen := c.ClockSkew(); seen {
		t.Fatal("clock skew should not be observed before first HTTP response")
	}
	if got := c.ContentionPause(); got != 75*time.Millisecond {
		t.Fatalf("ContentionPause = %v, want 75ms", got)
	}

	// Missing object -> ErrNotFound and records Date clock skew; 403 AccessDenied must not map to ErrNotFound.
	if _, _, err := c.Get(ctx, "missing"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("Get missing err = %v, want ErrNotFound", err)
	}
	if _, _, err := c.Get(ctx, "denied"); err == nil || errors.Is(err, store.ErrNotFound) {
		t.Fatalf("Get 403 AccessDenied must not map to ErrNotFound: %v", err)
	}
	if skew, seen := c.ClockSkew(); !seen || skew < 0 {
		t.Fatalf("ClockSkew = (%v, %v), want positive skew", skew, seen)
	}

	// PutIfAbsent + conflict + PutIfMatch + 404 match conflict + PutSnapshot.
	v1, ok, err := c.PutIfAbsent(ctx, "k1", []byte("one"))
	if err != nil || !ok || v1 == "" {
		t.Fatalf("PutIfAbsent = (%q, %v, %v)", v1, ok, err)
	}
	if _, ok, err := c.PutIfAbsent(ctx, "k1", []byte("two")); err != nil || ok {
		t.Fatalf("duplicate PutIfAbsent = (%v, %v), want conflict", ok, err)
	}
	if _, ok, err := c.PutIfMatch(ctx, "k1", []byte("bad"), `"stale"`); err != nil || ok {
		t.Fatalf("stale PutIfMatch = (%v, %v), want ConditionalRequestConflict -> false, nil", ok, err)
	}
	if _, ok, err := c.PutIfMatch(ctx, "absent", []byte("x"), `"e1"`); err != nil || ok {
		t.Fatalf("AllowPutMatch404 = (%v, %v), want false, nil", ok, err)
	}
	if _, ok, err := c.PutIfMatch(ctx, "k1", []byte("two"), "not-quoted"); err == nil || ok {
		t.Fatalf("invalid If-Match ETag should error, got ok=%v err=%v", ok, err)
	}
	v2, ok, err := c.PutIfMatch(ctx, "k1", []byte("two"), v1)
	if err != nil || !ok || v2 == v1 {
		t.Fatalf("PutIfMatch = (%q, %v, %v)", v2, ok, err)
	}
	body, gotV, err := c.Get(ctx, "k1")
	if err != nil || string(body) != "two" || gotV != v2 {
		t.Fatalf("Get = (%q, %q, %v)", body, gotV, err)
	}

	// Ambiguous 409, 503, and unquoted response ETag -> ErrOutcomeUnknown; 404 NoSuchBucket -> hard error.
	if _, _, err := c.PutIfAbsent(ctx, "ambiguous409", []byte("x")); !errors.Is(err, store.ErrOutcomeUnknown) {
		t.Fatalf("ambiguous 409 err = %v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := c.PutIfAbsent(ctx, "server503", []byte("x")); !errors.Is(err, store.ErrOutcomeUnknown) {
		t.Fatalf("503 err = %v, want ErrOutcomeUnknown", err)
	}
	if _, ok, err := c.PutIfMatch(ctx, "nobucket", []byte("x"), `"e1"`); ok || err == nil {
		t.Fatalf("404 NoSuchBucket must fail loudly: ok=%v err=%v", ok, err)
	}
	if _, _, err := c.PutIfAbsent(ctx, "badetag", []byte("x")); !errors.Is(err, store.ErrOutcomeUnknown) {
		t.Fatalf("bad response ETag err = %v, want ErrOutcomeUnknown", err)
	}

	// PutSnapshot validation and happy path.
	if _, err := c.PutSnapshot(ctx, "bad/key", bytes.NewReader([]byte("x")), 1); err == nil {
		t.Fatal("invalid snapshot key should fail")
	}
	snapKey := "data/do/test/snapshot/00000001.ltx"
	if ok, err := c.PutSnapshot(ctx, snapKey, bytes.NewReader([]byte("snap")), 4); err != nil || !ok {
		t.Fatalf("PutSnapshot = (%v, %v)", ok, err)
	}

	// Walk pagination & ErrStopWalk.
	items, err := c.List(ctx, "data/")
	if err != nil || len(items) != 2 || items[0].Key != "data/a" || items[1].Key != "data/b" {
		t.Fatalf("List = (%+v, %v)", items, err)
	}
	var stopped []string
	err = c.Walk(ctx, "data/", func(m store.ObjectMeta) error {
		stopped = append(stopped, m.Key)
		return store.ErrStopWalk
	})
	if err != nil || len(stopped) != 1 || stopped[0] != "data/a" {
		t.Fatalf("Walk ErrStopWalk = (%v, %v)", stopped, err)
	}

	// DeleteImmutable allowlist.
	if err := c.DeleteImmutable(ctx, "meta/do/test/leader.json"); err == nil {
		t.Fatal("DeleteImmutable must reject leader.json")
	}
	if err := c.DeleteImmutable(ctx, snapKey); err != nil {
		t.Fatalf("DeleteImmutable data/do/ err = %v", err)
	}

	// PutBlob validation, happy path, and DeleteImmutable allowlist.
	if _, err := c.PutBlob(ctx, "bad/blob", bytes.NewReader([]byte("x")), 1); err == nil {
		t.Fatal("invalid blob key should fail")
	}
	ak, _ := store.NewActorKey("v1/", "docs", "doc-1")
	blobKey := ak.Blob(store.NewID(), 1, strings.Repeat("cd", 32))
	if ok, err := c.PutBlob(ctx, blobKey, bytes.NewReader([]byte("blob")), 4); err != nil || !ok {
		t.Fatalf("PutBlob = (%v, %v)", ok, err)
	}
	if err := c.DeleteImmutable(ctx, blobKey); err != nil {
		t.Fatalf("DeleteImmutable blobs/ err = %v", err)
	}
}

type throttledErr struct{}

func (throttledErr) Error() string       { return "throttled" }
func (throttledErr) HTTPStatusCode() int { return http.StatusTooManyRequests }

func TestRequestThrottleBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := Request(ctx, func() (*int, error) {
		cancel()
		return nil, throttledErr{}
	})
	if !errors.Is(err, store.ErrThrottled) || !errors.Is(err, context.Canceled) {
		t.Fatalf("Request throttled err = %v, want ErrThrottled + Canceled", err)
	}
}

func TestClientConcurrentAutoRegion(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"e1"`)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	c := New(Options{
		Provider:        "R2",
		Endpoint:        srv.URL,
		Region:          "auto",
		Bucket:          "bkt",
		Prefix:          "v1/",
		AccessKeyID:     "k",
		SecretAccessKey: "s",
		UsePathStyle:    true,
	})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				body, etag, err := c.Get(context.Background(), "k1")
				if err != nil || string(body) != "ok" || etag != `"e1"` {
					t.Errorf("Get = (%q, %q, %v)", body, etag, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func BenchmarkClientGetAutoRegion(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"e1"`)
		_, _ = w.Write([]byte("hello"))
	}))
	defer srv.Close()

	c := New(Options{
		Provider:        "R2",
		Endpoint:        srv.URL,
		Region:          "auto",
		Bucket:          "bkt",
		Prefix:          "v1/",
		AccessKeyID:     "k",
		SecretAccessKey: "s",
		UsePathStyle:    true,
	})
	ctx := context.Background()
	if _, _, err := c.Get(ctx, "k1"); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := c.Get(ctx, "k1"); err != nil {
			b.Fatal(err)
		}
	}
}
