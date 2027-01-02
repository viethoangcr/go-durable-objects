package azblob

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestAzureConditionalListAndDelete(t *testing.T) {
	var puts atomic.Int32
	now := time.Now().UTC().Format(http.TimeFormat)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Date", now)
		if r.Header.Get("x-ms-version") != APIVersion {
			t.Errorf("unexpected x-ms-version: %q", r.Header.Get("x-ms-version"))
		}
		switch r.Method {
		case http.MethodPut:
			if r.Header.Get("x-ms-blob-type") != "BlockBlob" {
				t.Errorf("missing BlockBlob header")
			}
			switch puts.Add(1) {
			case 1:
				w.Header().Set("x-ms-error-code", "BlobAlreadyExists")
				w.WriteHeader(http.StatusConflict)
			case 2:
				w.Header().Set("x-ms-error-code", "ConditionNotMet")
				w.WriteHeader(http.StatusPreconditionFailed)
			default:
				w.Header().Set("ETag", "0x8DC12345") // unquoted Azure ETag
				w.WriteHeader(http.StatusCreated)
			}
		case http.MethodGet:
			if r.URL.Query().Get("comp") == "list" {
				w.Header().Set("Content-Type", "application/xml")
				if r.URL.Query().Get("marker") == "" {
					_, _ = w.Write([]byte(`<EnumerationResults><Blobs><Blob><Name>v1/a</Name><Properties><Content-Length>1</Content-Length><Last-Modified>` + now + `</Last-Modified></Properties></Blob></Blobs><NextMarker>p2</NextMarker></EnumerationResults>`))
					return
				}
				_, _ = w.Write([]byte(`<EnumerationResults><Blobs><Blob><Name>v1/b</Name><Properties><Content-Length>2</Content-Length><Last-Modified>` + now + `</Last-Modified></Properties></Blob></Blobs><NextMarker></NextMarker></EnumerationResults>`))
				return
			}
			w.Header().Set("ETag", "0x8DC12345")
			_, _ = w.Write([]byte("ok"))
		case http.MethodDelete:
			w.WriteHeader(http.StatusAccepted)
		}
	}))
	defer srv.Close()

	c, err := New(Config{
		Endpoint:   srv.URL,
		Account:    "devstoreaccount1",
		Container:  "c",
		Prefix:     "v1/",
		AccountKey: base64.StdEncoding.EncodeToString([]byte("secret-key-bytes")),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	if _, ok, err := c.PutIfAbsent(ctx, "a", []byte("1")); ok || err != nil {
		t.Fatalf("BlobAlreadyExists: ok=%v err=%v", ok, err)
	}
	if _, ok, err := c.PutIfMatch(ctx, "a", []byte("1"), `"0x8DC00001"`); ok || err != nil {
		t.Fatalf("ConditionNotMet: ok=%v err=%v", ok, err)
	}
	v, ok, err := c.PutIfAbsent(ctx, "a", []byte("1"))
	if err != nil || !ok || v != `"0x8DC12345"` {
		t.Fatalf("expected normalized quoted ETag, got v=%q ok=%v err=%v", v, ok, err)
	}
	items, err := c.List(ctx, "")
	if err != nil || len(items) != 2 || items[0].Key != "a" || items[1].Key != "b" {
		t.Fatalf("multi-page list failed: %v, %v", items, err)
	}
	var walked int
	err = c.Walk(ctx, "", func(meta store.ObjectMeta) error {
		walked++
		return store.ErrStopWalk
	})
	if err != nil || walked != 1 {
		t.Fatalf("ErrStopWalk failed: walked=%d err=%v", walked, err)
	}
	if err := c.DeleteImmutable(ctx, "data/do/x"); err != nil {
		t.Fatalf("delete failed: %v", err)
	}
	if !strings.HasPrefix(v, `"`) {
		t.Fatalf("unquoted version %q", v)
	}
	if _, seen := c.ClockSkew(); !seen {
		t.Fatal("expected clock skew observation")
	}
}

func TestAzureSharedKeyValidationAndDrainDelete(t *testing.T) {
	key := base64.StdEncoding.EncodeToString([]byte("secret-key-bytes"))
	if _, err := New(Config{
		Endpoint:   "http://127.0.0.1:10000/devstoreaccount1",
		Container:  "c",
		Prefix:     "v1/",
		AccountKey: key,
	}); err == nil {
		t.Fatal("expected error when AccountKey is set with empty Account")
	}
	c, err := New(Config{
		Endpoint:   "http://127.0.0.1:10000/devstoreaccount1",
		Account:    "devstoreaccount1",
		Container:  "c",
		Prefix:     "v1/",
		AccountKey: key,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	c.endpoint = srv.URL + "/devstoreaccount1"
	id := store.NewID()
	if err := c.DeleteImmutable(t.Context(), "meta/nodes/"+id.String()+".draining"); err != nil {
		t.Fatalf("expected .draining delete to succeed: %v", err)
	}
	if err := c.DeleteImmutable(t.Context(), store.DeadNodeKey(id)); err == nil {
		t.Fatal("expected archived heartbeat delete to be rejected")
	}
}

func TestAzureSharedKeyCanonicalSignature(t *testing.T) {
	rawKey := []byte("secret-key-bytes")
	key := base64.StdEncoding.EncodeToString(rawKey)
	fixedTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	fixedDate := fixedTime.Format(http.TimeFormat)

	sign := func(stringToSign string) string {
		mac := hmac.New(sha256.New, rawKey)
		mac.Write([]byte(stringToSign))
		return base64.StdEncoding.EncodeToString(mac.Sum(nil))
	}

	cases := []struct {
		name             string
		account          string
		method           string
		rawURL           string
		contentLength    int64
		headers          map[string]string
		wantStringToSign string
	}{
		{
			name:    "virtual host get",
			account: "myacct",
			method:  http.MethodGet,
			rawURL:  "https://myacct.blob.core.windows.net/mycontainer/v1/a",
			wantStringToSign: strings.Join([]string{
				"GET", "", "", "", "", "", "", "", "", "", "", "",
				"x-ms-date:" + fixedDate,
				"x-ms-version:" + APIVersion,
				"/myacct/mycontainer/v1/a",
			}, "\n"),
		},
		{
			name:    "virtual host container equals account",
			account: "myacct",
			method:  http.MethodGet,
			rawURL:  "https://myacct.blob.core.windows.net/myacct/v1/a",
			wantStringToSign: strings.Join([]string{
				"GET", "", "", "", "", "", "", "", "", "", "", "",
				"x-ms-date:" + fixedDate,
				"x-ms-version:" + APIVersion,
				"/myacct/myacct/v1/a",
			}, "\n"),
		},
		{
			name:    "azurite path style mixed case query",
			account: "devstoreaccount1",
			method:  http.MethodGet,
			rawURL:  "http://127.0.0.1:10000/devstoreaccount1/c/blob?Comp=List&Prefix=v1/",
			wantStringToSign: strings.Join([]string{
				"GET", "", "", "", "", "", "", "", "", "", "", "",
				"x-ms-date:" + fixedDate,
				"x-ms-version:" + APIVersion,
				"/devstoreaccount1/devstoreaccount1/c/blob",
				"comp:List",
				"prefix:v1/",
			}, "\n"),
		},
		{
			name:          "azurite path style put",
			account:       "devstoreaccount1",
			method:        http.MethodPut,
			rawURL:        "http://127.0.0.1:10000/devstoreaccount1/c/v1/a",
			contentLength: 5,
			headers: map[string]string{
				"x-ms-blob-type": "BlockBlob",
				"If-None-Match":  "*",
			},
			wantStringToSign: strings.Join([]string{
				"PUT", "", "", "5", "", "", "", "", "", "*", "", "",
				"x-ms-blob-type:BlockBlob",
				"x-ms-date:" + fixedDate,
				"x-ms-version:" + APIVersion,
				"/devstoreaccount1/devstoreaccount1/c/v1/a",
			}, "\n"),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := New(Config{
				Endpoint:   "http://127.0.0.1:10000/" + tc.account,
				Account:    tc.account,
				Container:  "c",
				AccountKey: key,
			})
			if err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequest(tc.method, tc.rawURL, nil)
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			c.authorizeAt(req, tc.contentLength, fixedTime)
			want := "SharedKey " + tc.account + ":" + sign(tc.wantStringToSign)
			if got := req.Header.Get("Authorization"); got != want {
				t.Fatalf("Authorization mismatch:\n got: %q\nwant: %q\nstringToSign:\n%s", got, want, tc.wantStringToSign)
			}
		})
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestAzureThrottling(t *testing.T) {
	const key = "data/do/x"
	ops := map[string]func(context.Context, *Client) error{
		"get": func(ctx context.Context, c *Client) error { _, _, err := c.Get(ctx, key); return err },
		"list": func(ctx context.Context, c *Client) error {
			items, err := c.List(ctx, "")
			if err == nil && len(items) != 2 {
				err = fmt.Errorf("%d items, want 2", len(items))
			}
			return err
		},
		"delete": func(ctx context.Context, c *Client) error { return c.DeleteImmutable(ctx, key) },
		"put": func(ctx context.Context, c *Client) error {
			_, _, err := c.PutIfAbsent(ctx, key, []byte("x"))
			return err
		},
		"get without waits": func(ctx context.Context, c *Client) error {
			_, _, err := c.Get(store.WithoutThrottleWaits(ctx), key)
			return err
		},
		"get canceled in the first wait": func(ctx context.Context, c *Client) error {
			ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			defer cancel()
			_, _, err := c.Get(ctx, key)
			return err
		},
	}
	for _, tc := range []struct {
		op, code           string
		status, failures   int
		requests           int
		throttled, unknown bool
	}{
		{"get", "ServerBusy", 503, 2, 3, false, false},
		{"get", "OperationTimedOut", 500, 2, 3, false, false},
		{"get", "ServerBusy", 503, 9, 4, true, false},
		{"get", "InternalError", 500, 1, 1, false, false},
		{"get without waits", "ServerBusy", 503, 9, 1, true, false},
		{"get canceled in the first wait", "ServerBusy", 503, 9, 1, true, false},
		{"list", "ServerBusy", 503, 2, 4, false, false}, // the first page is retried, not visited twice
		{"delete", "OperationTimedOut", 500, 2, 3, false, false},
		{"put", "ServerBusy", 503, 9, 1, true, true},
		{"put", "OperationTimedOut", 500, 9, 1, true, true},
		{"put", "InternalError", 500, 9, 1, false, true},
		{"put", "TooManyRequests", 429, 9, 3, true, false},
	} {
		t.Run(fmt.Sprint(tc.op, tc.status, tc.code, tc.failures), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, err := New(Config{Account: "a", Container: "c", BearerToken: "t"})
				if err != nil {
					t.Fatal(err)
				}
				requests := 0
				c.httpClient.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
					requests++
					w := httptest.NewRecorder()
					switch {
					case requests <= tc.failures:
						w.Header().Set("x-ms-error-code", tc.code)
						w.WriteHeader(tc.status)
					case r.Method == http.MethodDelete:
						w.WriteHeader(http.StatusAccepted)
					case r.URL.Query().Get("comp") == "list":
						next := "<NextMarker>p2</NextMarker>"
						if r.URL.Query().Get("marker") != "" {
							next = ""
						}
						fmt.Fprintf(w, `<EnumerationResults><Blobs><Blob><Name>a</Name><Properties><Content-Length>1</Content-Length><Last-Modified>%s</Last-Modified></Properties></Blob></Blobs>%s</EnumerationResults>`, time.Now().UTC().Format(http.TimeFormat), next)
					default:
						w.Header().Set("ETag", "0x1")
					}
					return w.Result(), nil
				})
				start := time.Now()
				err = ops[tc.op](t.Context(), c)
				if (err != nil) != (tc.failures >= tc.requests) || requests != tc.requests ||
					errors.Is(err, store.ErrThrottled) != tc.throttled || errors.Is(err, store.ErrOutcomeUnknown) != tc.unknown {
					t.Fatalf("%d requests, want %d: %v", requests, tc.requests, err)
				}
				maxWait := 1050 * time.Millisecond
				if tc.op == "put" && tc.status == http.StatusTooManyRequests {
					maxWait = 4 * time.Second
				}
				if waited := time.Since(start); waited > maxWait {
					t.Fatalf("waited %v (max %v)", waited, maxWait)
				}
			})
		})
	}
}

func TestAzureDeleteImmutableRejectsContainerNotFound(t *testing.T) {
	for _, tc := range []struct {
		name       string
		headerCode string
		body       string
		wantErr    bool
	}{
		{name: "blob not found header", headerCode: "BlobNotFound", wantErr: false},
		{name: "empty 404 code", wantErr: false},
		{name: "container not found header", headerCode: "ContainerNotFound", wantErr: true},
		{name: "container not found xml", body: `<Error><Code>ContainerNotFound</Code><Message>missing</Message></Error>`, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := New(Config{Account: "a", Container: "c", BearerToken: "t"})
			if err != nil {
				t.Fatal(err)
			}
			c.httpClient.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
				w := httptest.NewRecorder()
				if tc.headerCode != "" {
					w.Header().Set("x-ms-error-code", tc.headerCode)
				}
				w.WriteHeader(http.StatusNotFound)
				if tc.body != "" {
					_, _ = w.WriteString(tc.body)
				}
				return w.Result(), nil
			})
			err = c.DeleteImmutable(t.Context(), "data/do/x")
			if (err != nil) != tc.wantErr {
				t.Fatalf("DeleteImmutable err = %v, wantErr=%v", err, tc.wantErr)
			}
		})
	}
}

func TestAzurePut429Retries(t *testing.T) {
	t.Run("transient_429_succeeds_on_retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, err := New(Config{Account: "a", Container: "c", BearerToken: "t"})
			if err != nil {
				t.Fatal(err)
			}
			var attempts int
			var lastBody string
			c.httpClient.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
				attempts++
				var buf strings.Builder
				if r.Body != nil {
					b := make([]byte, 64)
					n, _ := r.Body.Read(b)
					buf.Write(b[:n])
				}
				lastBody = buf.String()
				w := httptest.NewRecorder()
				if attempts <= 2 {
					w.Header().Set("x-ms-error-code", "TooManyRequests")
					w.WriteHeader(http.StatusTooManyRequests)
					return w.Result(), nil
				}
				w.Header().Set("ETag", "0x2")
				w.WriteHeader(http.StatusCreated)
				return w.Result(), nil
			})
			start := time.Now()
			v, ok, err := c.PutIfAbsent(t.Context(), "data/do/x", []byte("payload"))
			if err != nil || !ok || v != `"0x2"` || attempts != 3 || lastBody != "payload" {
				t.Fatalf("PutIfAbsent 429 retry: v=%q ok=%v err=%v attempts=%d body=%q", v, ok, err, attempts, lastBody)
			}
			if waited := time.Since(start); waited < 3*time.Second || waited > 4*time.Second {
				t.Fatalf("waited %v, want ~3s..3.5s", waited)
			}
		})
	})

	t.Run("exhausted_429_returns_throttled_not_unknown", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, err := New(Config{Account: "a", Container: "c", BearerToken: "t"})
			if err != nil {
				t.Fatal(err)
			}
			var attempts int
			c.httpClient.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
				attempts++
				w := httptest.NewRecorder()
				w.Header().Set("x-ms-error-code", "TooManyRequests")
				w.WriteHeader(http.StatusTooManyRequests)
				return w.Result(), nil
			})
			start := time.Now()
			_, ok, err := c.PutIfMatch(t.Context(), "data/do/x", []byte("payload"), `"0x1"`)
			if ok || !errors.Is(err, store.ErrThrottled) || errors.Is(err, store.ErrOutcomeUnknown) || attempts != 3 {
				t.Fatalf("exhausted 429: ok=%v err=%v attempts=%d", ok, err, attempts)
			}
			if waited := time.Since(start); waited < 3*time.Second || waited > 4*time.Second {
				t.Fatalf("waited %v, want ~3s..3.5s", waited)
			}
		})
	})

	t.Run("canceled_during_429_wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, err := New(Config{Account: "a", Container: "c", BearerToken: "t"})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			c.httpClient.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
				w := httptest.NewRecorder()
				w.Header().Set("x-ms-error-code", "TooManyRequests")
				w.WriteHeader(http.StatusTooManyRequests)
				return w.Result(), nil
			})
			_, _, err = c.PutIfAbsent(ctx, "data/do/x", []byte("payload"))
			if !errors.Is(err, store.ErrThrottled) || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, store.ErrOutcomeUnknown) {
				t.Fatalf("canceled 429 wait err = %v, want ErrThrottled + DeadlineExceeded", err)
			}
		})
	})
}

// The HTTP transport closes a request body that is an io.Closer, such as the
// scratch file of a snapshot. A retry must still send the complete file.
func TestAzurePutSnapshot429RetriesFile(t *testing.T) {
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		bodies = append(bodies, string(b))
		if len(bodies) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Header().Set("ETag", `"0x2"`)
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()
	c, err := New(Config{Endpoint: srv.URL, Container: "c", BearerToken: "t"})
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.CreateTemp(t.TempDir(), "snapshot")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString("payload"); err != nil {
		t.Fatal(err)
	}
	ok, err := c.PutSnapshot(t.Context(), "data/do/x/snapshot/1.ltx", f, 7)
	if err != nil || !ok || !slices.Equal(bodies, []string{"payload", "payload"}) {
		t.Fatalf("PutSnapshot: ok=%v err=%v bodies=%q", ok, err, bodies)
	}
	if _, err := f.Stat(); err != nil {
		t.Fatalf("PutSnapshot closed the caller's file: %v", err)
	}
}

func TestAzureOpenRange(t *testing.T) {
	payload := []byte("0123456789abcdef")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("Range") {
		case "bytes=2-5":
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[2:6])
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		}
	}))
	defer srv.Close()
	c, err := New(Config{Endpoint: srv.URL, Container: "c", BearerToken: "t"})
	if err != nil {
		t.Fatal(err)
	}
	rc, err := c.OpenRange(t.Context(), "data/do/x/snapshot/1.ltx", 2, 4)
	if err != nil {
		t.Fatalf("OpenRange: %v", err)
	}
	got, err := io.ReadAll(rc)
	if err != nil || rc.Close() != nil || string(got) != "2345" {
		t.Fatalf("got=%q err=%v", got, err)
	}
	if _, err := c.OpenRange(t.Context(), "data/do/x/snapshot/1.ltx", 4, 4); !errors.Is(err, store.ErrRangeUnsupported) {
		t.Fatalf("expected ErrRangeUnsupported on 200 OK partial range, got %v", err)
	}
}
