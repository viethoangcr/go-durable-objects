package azblob

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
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
	// Verify Azurite path-style endpoint is not double-prefixed and mixed-case query keys are lowercased with values.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	c.endpoint = srv.URL + "/devstoreaccount1"
	req, err := http.NewRequest(http.MethodGet, c.endpoint+"/c/blob?Comp=List&Prefix=v1/", nil)
	if err != nil {
		t.Fatal(err)
	}
	c.authorize(req, 0)
	if !strings.HasPrefix(req.Header.Get("Authorization"), "SharedKey devstoreaccount1:") {
		t.Fatalf("unexpected auth header: %q", req.Header.Get("Authorization"))
	}
	id := store.NewID()
	if err := c.DeleteImmutable(t.Context(), "meta/nodes/"+id.String()+".draining"); err != nil {
		t.Fatalf("expected .draining delete to succeed: %v", err)
	}
	if err := c.DeleteImmutable(t.Context(), "meta/nodes/"+id.String()+".json"); err == nil {
		t.Fatal("expected live heartbeat .json delete to be rejected")
	}
	ak, _ := store.NewActorKey("v1/", "docs", "doc-1")
	blobKey := ak.Blob(id, 1, strings.Repeat("ef", 32))
	if err := c.DeleteImmutable(t.Context(), blobKey); err != nil {
		t.Fatalf("expected canonical blob key delete to succeed: %v", err)
	}
	if _, err := c.PutBlob(t.Context(), "meta/do/bad/leader.json", strings.NewReader("x"), 1); err == nil {
		t.Fatal("expected PutBlob to reject non-blob key")
	}
}
