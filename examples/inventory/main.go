// Command inventory is a minimal service that embeds godo. It builds from any
// Go module and uses only the public packages.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	godo "github.com/viethoangcr/go-durable-objects"

	"github.com/viethoangcr/go-durable-objects/examples/inventory/internal/actors/inventory"
)

func main() {
	local := flag.Bool("local", false, "development only: lose all state at process exit")
	addr := flag.String("http", "127.0.0.1:8080", "HTTP listen address")
	health := flag.String("health", "", "address for /ready and /metrics; empty disables them")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *local, *addr, *health); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, local bool, addr, health string) error {
	load := godo.ConfigFromEnv
	if local {
		load = godo.LocalConfigFromEnv
	}
	cfg, err := load()
	if err != nil {
		return err
	}
	if dir := os.Getenv("CACHE_DIR"); dir != "" && !local {
		cfg.Actor.Dir = dir
		cfg.Server.CleanOwnedCacheDir = true // storage is the source of truth
	}
	cfg.Server.HTTPAddr = addr
	cfg.Server.GRPCAddr = "" // HTTP only
	cfg.Server.HealthAddr = health
	app, err := godo.New(cfg)
	if err != nil {
		return err
	}
	if err := app.Register(inventory.Namespace, inventory.Definition()); err != nil {
		return err
	}
	if err := app.Start(ctx); err != nil {
		return err
	}
	log.Printf("listening on http://%s", app.HTTPAddr())
	err = app.Run(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		// Admitted turns are still draining; exiting now would interrupt them.
		return errors.Join(err, app.Shutdown(context.Background()))
	}
	return err
}
