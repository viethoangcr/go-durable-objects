// Command server runs the actors. It has no client authentication: keep it on a
// private network and let only cmd/upstream call it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	godo "github.com/viethoangcr/go-durable-objects"

	"github.com/viethoangcr/go-durable-objects/examples/starter/template/internal/actors/counter"
)

// version is set by the Dockerfile. During a rolling upgrade, actors move to the
// replica with the highest version.
var version = "dev"

func main() {
	local := flag.Bool("local", false, "development only: lose all state at process exit")
	addr := flag.String("http", "127.0.0.1:8080", "HTTP listen address")
	health := flag.String("health", "127.0.0.1:7001", "address for /ready and /metrics")
	flag.Parse()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *local, *addr, *health); err != nil {
		slog.Error("server failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, local bool, addr, health string) error {
	cfg, err := loadConfig(ctx, local)
	if err != nil {
		return err
	}
	cfg.Server.HTTPAddr = addr
	cfg.Server.GRPCAddr = "" // HTTP only
	cfg.Server.HealthAddr = health
	app, err := godo.New(cfg)
	if err != nil {
		return err
	}
	if err := app.Register(counter.Namespace, counter.Definition()); err != nil {
		return err
	}
	if err := app.Start(ctx); err != nil {
		return err
	}
	slog.Info("listening", "url", "http://"+app.HTTPAddr(), "version", version, "volatile", local, "cluster", cfg.Cluster.Enabled)
	err = app.Run(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		// Admitted turns are still draining; exiting now would interrupt them.
		return errors.Join(err, app.Shutdown(context.Background()))
	}
	return err
}

func loadConfig(ctx context.Context, local bool) (godo.Config, error) {
	if local {
		return godo.LocalConfigFromEnv()
	}
	cfg, err := godo.ConfigFromEnv()
	if err != nil {
		return cfg, err
	}
	if dir := os.Getenv("CACHE_DIR"); dir != "" {
		cfg.Actor.Dir = dir
		cfg.Server.CleanOwnedCacheDir = true // storage is the source of truth
	}
	ip := os.Getenv("POD_IP")
	if ip == "" {
		return cfg, nil // one replica
	}
	if net.ParseIP(ip) == nil {
		return cfg, fmt.Errorf("invalid POD_IP %q", ip)
	}
	cfg.Cluster.Enabled = true
	cfg.Cluster.AdvertiseAddr = net.JoinHostPort(ip, "7000")
	cfg.Cluster.PeerTLSDir = "/peer"
	cfg.Cluster.BinaryVersion = version
	// Together these must stay below terminationGracePeriodSeconds.
	cfg.Cluster.DrainCordonDelay = 15 * time.Second
	cfg.Server.ShutdownTimeout = 50 * time.Second
	cfg.Server.OnLeaseLoss = func() {
		if ctx.Err() == nil {
			os.Exit(1) // another replica may own the actors now
		}
	}
	return cfg, nil
}
