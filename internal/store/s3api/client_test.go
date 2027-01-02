package s3api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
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

	// Ambiguous 409 and unquoted response ETag -> ErrOutcomeUnknown; 404 NoSuchBucket -> hard error.
	if _, _, err := c.PutIfAbsent(ctx, "ambiguous409", []byte("x")); !errors.Is(err, store.ErrOutcomeUnknown) {
		t.Fatalf("ambiguous 409 err = %v, want ErrOutcomeUnknown", err)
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
}

type throttledErr struct{}

func (throttledErr) Error() string       { return "throttled" }
func (throttledErr) HTTPStatusCode() int { return http.StatusTooManyRequests }

func TestRequestThrottleBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := Request(ctx, false, func() (*int, error) {
		cancel()
		return nil, throttledErr{}
	})
	if !errors.Is(err, store.ErrThrottled) || !errors.Is(err, context.Canceled) {
		t.Fatalf("Request throttled err = %v, want ErrThrottled + Canceled", err)
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSlowDown(t *testing.T) {
	const key = "data/do/x"
	for _, tc := range []struct {
		op                 string
		status, failures   int
		requests           int
		waited             time.Duration // at least
		throttled, unknown bool
	}{
		{"get", 503, 2, 3, 300 * time.Millisecond, false, false},
		{"get", 503, 9, 4, 700 * time.Millisecond, true, false},
		{"list", 503, 2, 3, 300 * time.Millisecond, false, false},
		{"delete", 503, 2, 3, 300 * time.Millisecond, false, false},
		{"put", 503, 9, 1, 0, true, true},
		{"put", 500, 9, 1, 0, false, true},
		{"put", 429, 9, 3, 3 * time.Second, true, false},
	} {
		t.Run(fmt.Sprint(tc.op, tc.status, tc.failures), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				c := New(Options{Endpoint: "http://s3.test", Region: "auto", Bucket: "b", AccessKeyID: "k", SecretAccessKey: "s", UsePathStyle: true})
				requests := 0
				c.s3 = s3.New(c.s3.Options(), func(o *s3.Options) {
					o.HTTPClient = &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
						requests++
						w := httptest.NewRecorder()
						if requests <= tc.failures {
							w.WriteHeader(tc.status)
							_, _ = io.WriteString(w, `<Error><Code>SlowDown</Code></Error>`)
						} else if tc.op == "list" {
							_, _ = io.WriteString(w, `<ListBucketResult></ListBucketResult>`)
						} else {
							w.Header().Set("ETag", `"e1"`)
						}
						return w.Result(), nil
					})}
				})
				start := time.Now()
				var err error
				switch tc.op {
				case "get":
					_, _, err = c.Get(ctx, key)
				case "list":
					_, err = c.List(ctx, "")
				case "delete":
					err = c.DeleteImmutable(ctx, key)
				case "put":
					_, _, err = c.PutIfAbsent(ctx, key, []byte("x"))
				}
				if (err != nil) != (tc.failures >= tc.requests) || requests != tc.requests ||
					errors.Is(err, store.ErrThrottled) != tc.throttled || errors.Is(err, store.ErrOutcomeUnknown) != tc.unknown {
					t.Fatalf("%d requests, want %d: %v", requests, tc.requests, err)
				}
				if waited := time.Since(start); waited < tc.waited || waited > tc.waited*3/2 {
					t.Fatalf("waited %v, want about %v", waited, tc.waited)
				}
			})
		})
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

func TestClientOpenRangeAndPutSnapshotVerified(t *testing.T) {
	payload := []byte("0123456789abcdef")
	sum := sha256.Sum256(payload)
	hexSum := hex.EncodeToString(sum[:])
	b64Sum := base64.StdEncoding.EncodeToString(sum[:])
	var rejectChecksum bool
	var headChecksum bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			if rng := r.Header.Get("Range"); rng == "bytes=4-9" {
				w.Header().Set("Content-Range", "bytes 4-9/16")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[4:10])
				return
			}
			w.Header().Set("ETag", `"e1"`)
			_, _ = w.Write(payload)
		case http.MethodPut:
			if rejectChecksum && r.Header.Get("x-amz-checksum-sha256") != "" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `<Error><Code>InvalidRequest</Code></Error>`)
				return
			}
			w.Header().Set("ETag", `"e2"`)
			if got := r.Header.Get("x-amz-checksum-sha256"); got != "" {
				w.Header().Set("x-amz-checksum-sha256", got)
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodHead:
			w.Header().Set("ETag", `"e2"`)
			if headChecksum {
				w.Header().Set("x-amz-checksum-sha256", b64Sum)
			}
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	c := New(Options{
		Provider: "S3", Endpoint: srv.URL, Region: "us-east-1", Bucket: "bkt",
		Prefix: "v1/", AccessKeyID: "k", SecretAccessKey: "s", UsePathStyle: true,
	})
	ctx := t.Context()

	rc, err := c.OpenRange(ctx, "data/do/x/snapshot/1.ltx", 4, 6)
	if err != nil {
		t.Fatalf("OpenRange: %v", err)
	}
	got, err := io.ReadAll(rc)
	if err != nil || rc.Close() != nil || string(got) != "456789" {
		t.Fatalf("OpenRange got=%q err=%v", got, err)
	}

	headChecksum = true
	applied, verified, err := c.PutSnapshotVerified(ctx, "data/do/x/snapshot/1.ltx", bytes.NewReader(payload), int64(len(payload)), hexSum)
	if err != nil || !applied || !verified {
		t.Fatalf("PutSnapshotVerified expected verified: applied=%v verified=%v err=%v", applied, verified, err)
	}

	headChecksum = false
	applied, verified, err = c.PutSnapshotVerified(ctx, "data/do/x/snapshot/2.ltx", bytes.NewReader(payload), int64(len(payload)), hexSum)
	if err != nil || !applied || verified {
		t.Fatalf("PutSnapshotVerified without HEAD checksum: applied=%v verified=%v err=%v", applied, verified, err)
	}

	rejectChecksum = true
	applied, verified, err = c.PutSnapshotVerified(ctx, "data/do/x/snapshot/3.ltx", bytes.NewReader(payload), int64(len(payload)), hexSum)
	if err != nil || !applied || verified {
		t.Fatalf("PutSnapshotVerified fallback on reject: applied=%v verified=%v err=%v", applied, verified, err)
	}
}
