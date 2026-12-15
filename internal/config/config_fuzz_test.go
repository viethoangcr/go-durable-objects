package config

import (
	"strings"
	"testing"
)

func FuzzParseBucket(f *testing.F) {
	for _, seed := range []string{
		"r2://actors-prod/cluster", "s3://actors", "az://container/a/b",
		"", "r2://bad.name", "s3://host/../b", "s3://user:pw@host",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		bucket, err := parseBucket(raw)
		if err != nil {
			return
		}
		switch bucket.Scheme {
		case "r2", "s3", "az":
		default:
			t.Fatalf("accepted scheme %q for %q", bucket.Scheme, raw)
		}
		if bucket.Name == "" || !strings.HasSuffix(bucket.Prefix, "v1/") || strings.HasPrefix(bucket.Prefix, "/") {
			t.Fatalf("invalid bucket %+v for %q", bucket, raw)
		}
	})
}
