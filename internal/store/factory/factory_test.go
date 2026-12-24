package factory

import (
	"encoding/base64"
	"testing"

	"github.com/viethoangcr/go-durable-objects/internal/store/azblob"
	"github.com/viethoangcr/go-durable-objects/internal/store/s3store"
)

func TestOpenProvidersAndValidation(t *testing.T) {
	if _, err := OpenR2("https://example.invalid", "b", "v1/", "", ""); err == nil {
		t.Fatal("expected r2 missing credentials error")
	}
	if _, err := OpenR2("https://example.r2.cloudflarestorage.com", "bucket", "v1/", "ak", "sk"); err != nil {
		t.Fatalf("r2 open failed: %v", err)
	}
	if _, err := OpenS3(s3store.Config{
		Endpoint:        "https://s3.us-east-1.amazonaws.com",
		Region:          "us-east-1",
		Bucket:          "bucket",
		Prefix:          "v1/",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
	}); err != nil {
		t.Fatalf("s3 open failed: %v", err)
	}
	if _, err := OpenS3(s3store.Config{
		Region: "us-east-1",
		Bucket: "bucket",
		Prefix: "v1/",
	}); err == nil {
		t.Fatal("expected s3 missing credentials error")
	}
	if _, err := OpenAzure(azblob.Config{
		Account:    "acct",
		Container:  "container",
		Prefix:     "v1/",
		AccountKey: base64.StdEncoding.EncodeToString([]byte("secret-key-bytes")),
	}); err != nil {
		t.Fatalf("az open failed: %v", err)
	}
	if _, err := OpenAzure(azblob.Config{
		Container:  "container",
		Prefix:     "v1/",
		AccountKey: base64.StdEncoding.EncodeToString([]byte("secret-key-bytes")),
	}); err == nil {
		t.Fatal("expected az missing account error with Shared Key")
	}
}
