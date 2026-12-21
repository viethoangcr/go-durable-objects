package config

import (
	"strings"
	"testing"
)

func TestCatalogCompleteness(t *testing.T) {
	items := Catalog()
	if len(items) == 0 {
		t.Fatal("catalog must not be empty")
	}
	seen := make(map[string]SettingDoc, len(items))
	durableCount := 0
	for _, s := range items {
		if s.Name == "" || s.Subsystem == "" || s.Default == "" || s.Range == "" || s.Meaning == "" || s.Tuning == "" {
			t.Errorf("incomplete catalog entry: %+v", s)
		}
		if _, dup := seen[s.Name]; dup {
			t.Errorf("duplicate catalog entry: %s", s.Name)
		}
		seen[s.Name] = s
		if s.DurableOnly {
			durableCount++
		}
	}
	if len(DurableOnlyEnvVars) != 27 || len(DurableOnlyEnvVars) != durableCount {
		t.Errorf("DurableOnlyEnvVars count = %d (catalog durable = %d), want 27", len(DurableOnlyEnvVars), durableCount)
	}
	for _, name := range DurableOnlyEnvVars {
		doc, ok := seen[name]
		if !ok {
			t.Errorf("DurableOnlyEnvVars entry %s missing from Catalog()", name)
			continue
		}
		if !doc.DurableOnly {
			t.Errorf("Catalog() entry %s must set DurableOnly=true", name)
		}
	}
	formatted := FormatCatalog()
	for _, s := range items {
		if !strings.Contains(formatted, s.Name) {
			t.Errorf("FormatCatalog() missing %s", s.Name)
		}
	}
}

func TestCatalogCoversAllParsedEnvVars(t *testing.T) {
	known := make(map[string]bool)
	for _, s := range Catalog() {
		known[s.Name] = true
	}
	queried := make(map[string]bool)
	record := func(k string) string {
		queried[k] = true
		return ""
	}
	if _, err := load(func(k string) (string, bool) {
		queried[k] = true
		if k == "BUCKET_URL" {
			return "s3://actors", true
		}
		return "", false
	}); err != nil {
		t.Fatalf("load: %v", err)
	}
	if _, err := loadRuntime(record); err != nil {
		t.Fatalf("loadRuntime: %v", err)
	}
	for _, scheme := range []string{"r2", "s3", "az"} {
		_ = loadStore(Bucket{Scheme: scheme, Name: "actors", Prefix: "v1/"}, record)
	}
	for name := range queried {
		if !known[name] {
			t.Errorf("env var %s is read by config loader but missing from Catalog()", name)
		}
	}
}
