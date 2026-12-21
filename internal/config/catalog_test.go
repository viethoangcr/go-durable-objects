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
	for _, s := range items {
		if s.Name == "" || s.Subsystem == "" || s.Default == "" || s.Range == "" || s.Meaning == "" || s.Tuning == "" {
			t.Errorf("incomplete catalog entry: %+v", s)
		}
		if _, dup := seen[s.Name]; dup {
			t.Errorf("duplicate catalog entry: %s", s.Name)
		}
		seen[s.Name] = s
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
