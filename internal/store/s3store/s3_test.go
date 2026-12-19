package s3store

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestNewAndS3Semantics(t *testing.T) {
	if _, err := New(Config{Bucket: "b", AccessKeyID: "ak"}); err == nil {
		t.Fatal("expected missing secret key error")
	}
	if _, err := New(Config{Endpoint: "http://example.com", Region: "us-east-1", Bucket: "b", AccessKeyID: "ak", SecretAccessKey: "sk"}); err == nil {
		t.Fatal("expected non-loopback HTTP endpoint error")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
	}))
	defer srv.Close()

	c, err := New(Config{
		Endpoint:        srv.URL,
		Bucket:          "b",
		Prefix:          "v1/",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := c.ContentionPause(); got != 50*time.Millisecond {
		t.Fatalf("ContentionPause = %v, want 50ms", got)
	}
	// S3-specific: guarded PutIfMatch receiving 404 NoSuchKey maps to definite conflict (false, nil).
	if _, ok, err := c.PutIfMatch(t.Context(), "k", []byte("a"), `"v1"`); ok || err != nil {
		t.Fatalf("S3 guarded 404 NoSuchKey = (%v, %v), want (false, nil)", ok, err)
	}
}
