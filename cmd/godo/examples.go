package main

import (
	"fmt"
	"net/http"
	"time"

	"github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/examples/agents"
	"github.com/viethoangcr/go-durable-objects/examples/demo"
)

func newStandaloneApp(cfg godo.Config) (*godo.App, error) {
	return newDemoApp(cfg, "")
}

func newDemoApp(cfg godo.Config, counterSchema string) (*godo.App, error) {
	cfg.Server.HTTPWrap = func(h http.Handler) http.Handler { return buildPublicMux(h) }
	app, err := godo.New(cfg)
	if err != nil {
		return nil, err
	}
	reg := demo.Registry()
	if counterSchema != "" && counterSchema != "1" {
		if counterSchema != "2" {
			return nil, fmt.Errorf("invalid COUNTER_SCHEMA")
		}
		def := reg["counter"]
		def.Migrations = append(def.Migrations, "ALTER TABLE counter ADD COLUMN upgraded INTEGER NOT NULL DEFAULT 1")
		reg["counter"] = def
	}
	if cfg.Alarms.Enabled {
		demo.EnableAlarms(reg)
	}
	if cfg.Volatile || cfg.Alarms.Enabled {
		reg[agents.Namespace] = agents.Definition(app.Invoke, !cfg.Volatile)
	}
	if err := app.RegisterAll(reg); err != nil {
		return nil, err
	}
	return app, nil
}

func applyWriteBehind(registry actor.Registry, windows map[string]time.Duration) error {
	for ns, window := range windows {
		def, ok := registry[ns]
		if !ok {
			return fmt.Errorf("unknown namespace %q in WRITE_BEHIND_WINDOWS", ns)
		}
		def.WriteBehindWindow = window
		registry[ns] = def
	}
	return nil
}
