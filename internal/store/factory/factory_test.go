package factory

import (
	"encoding/base64"
	"testing"
)

func TestOpenSchemesAndValidation(t *testing.T) {
	if _, err := Open(Options{Scheme: "gcs", Bucket: "b", Prefix: "v1/"}); err == nil {
		t.Fatal("expected unsupported scheme error")
	}
	if _, err := Open(Options{Scheme: "r2", Endpoint: "https://example.invalid", Bucket: "b", Prefix: "v1/"}); err == nil {
		t.Fatal("expected r2 missing credentials error")
	}
	if _, err := Open(Options{
		Scheme:          "r2",
		Endpoint:        "https://example.r2.cloudflarestorage.com",
		Bucket:          "bucket",
		Prefix:          "v1/",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
	}); err != nil {
		t.Fatalf("r2 open failed: %v", err)
	}
	if _, err := Open(Options{
		Scheme:          "s3",
		Endpoint:        "https://s3.us-east-1.amazonaws.com",
		Region:          "us-east-1",
		Bucket:          "bucket",
		Prefix:          "v1/",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
	}); err != nil {
		t.Fatalf("s3 open failed: %v", err)
	}
	if _, err := Open(Options{
		Scheme:          "az",
		Account:         "acct",
		Bucket:          "container",
		Prefix:          "v1/",
		SecretAccessKey: base64.StdEncoding.EncodeToString([]byte("secret-key-bytes")),
	}); err != nil {
		t.Fatalf("az open failed: %v", err)
	}
	if _, err := Open(Options{
		Scheme:          "az",
		Bucket:          "container",
		Prefix:          "v1/",
		SecretAccessKey: base64.StdEncoding.EncodeToString([]byte("secret-key-bytes")),
	}); err == nil {
		t.Fatal("expected az missing account error with Shared Key")
	}
}
