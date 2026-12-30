package main

import (
	"testing"

	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/examples/demo"
	"github.com/viethoangcr/go-durable-objects/examples/internal/actors/agent"
)

// Servers from before migration digests compare exact text, so even a final
// newline in a deployed file would break a rolling upgrade from them.
func TestDeployedMigrationsKeepTheirText(t *testing.T) {
	registry := demo.Registry()
	registry[agent.Namespace] = agent.Definition(nil, false)
	schemas := durable.RegistrySchemas(registry)
	for namespace, want := range map[string]string{
		"agent":    "7f69a4c43f47fc64",
		"chatroom": "6b60a13a61b3e0be",
		"counter":  "c6adb877e2da787f",
		"document": "2e361488b87cf080",
	} {
		if got := schemas[namespace].History; len(got) == 0 || got[0] != want {
			t.Errorf("%s migration 1 changed: history %v, want %s first", namespace, got, want)
		}
	}
}
