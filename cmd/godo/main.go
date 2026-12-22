// Command godo serves example actors backed by R2 or volatile local storage.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/cluster"
	"github.com/viethoangcr/go-durable-objects/internal/config"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	"github.com/viethoangcr/go-durable-objects/internal/version"
)

func main() {
	local := flag.Bool("local", false, "development only: lose all state at process exit")
	pod := flag.Bool("pod", false, "serve on all interfaces; own /data/godo-cache on a private emptyDir")
	showVersion := flag.Bool("version", false, "print version and exit")
	helpConfig := flag.Bool("help-config", false, "print all configuration environment variables with meaning and tuning guidance, then exit")
	flag.Parse()
	if *showVersion {
		fmt.Println(version.String())
		return
	}
	if *helpConfig {
		fmt.Print(config.FormatCatalog())
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, *local, *pod); err != nil {
		log.Fatal(err)
	}
}

// runApp waits for admitted turns to drain even when Run's shutdown deadline
// expires, because exiting the process would discard provisional writes.
func runApp(ctx context.Context, app *godo.App) error {
	if err := app.Start(ctx); err != nil {
		return err
	}
	log.Printf("HTTP %s, gRPC %s", app.HTTPAddr(), app.GRPCAddr())
	err := app.Run(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	log.Print("shutdown deadline expired; waiting for actors to drain")
	return errors.Join(err, app.Shutdown(context.Background()))
}

func serve(ctx context.Context, local, pod bool) error {
	shutdown, err := telemetry.Configure(ctx)
	if err != nil {
		return err
	}
	defer shutdown()
	if local {
		if pod {
			return fmt.Errorf("-pod requires durable mode")
		}
		appCfg, err := godo.LocalConfigFromEnv()
		if err != nil {
			return err
		}
		app, err := newStandaloneApp(appCfg)
		if err != nil {
			return err
		}
		log.Print("VOLATILE development server: all state lost on exit")
		return runApp(ctx, app)
	}
	if !pod || os.Getenv("POD_IP") == "" {
		appCfg, err := godo.ConfigFromEnv()
		if err != nil {
			return err
		}
		if pod {
			appCfg.Actor.Dir = "/data/godo-cache"
			appCfg.Server.CleanOwnedCacheDir = true
			appCfg.Server.HTTPAddr = ":8080"
			appCfg.Server.GRPCAddr = ":9090"
			appCfg.Server.HealthAddr = ":7000"
		}
		app, err := newStandaloneApp(appCfg)
		if err != nil {
			return err
		}
		return runApp(ctx, app)
	}
	cfg, err := godo.ConfigFromEnv()
	if err != nil {
		return err
	}
	rt, err := config.LoadRuntime()
	if err != nil {
		return err
	}
	opts := cfg.Actor
	registry := counter()
	if cfg.Alarms.Enabled {
		enableAlarms(registry)
	}
	if err := applyWriteBehind(registry, cfg.WriteBehindWindows); err != nil {
		return err
	}
	ip := os.Getenv("POD_IP")
	if net.ParseIP(ip) == nil {
		return fmt.Errorf("invalid POD_IP")
	}
	creds, err := cluster.Credentials("/peer")
	if err != nil {
		return err
	}
	def := registry["counter"]
	switch os.Getenv("COUNTER_SCHEMA") {
	case "1", "":
	case "2":
		def.Migrations = append(def.Migrations, "ALTER TABLE counter ADD COLUMN upgraded INTEGER NOT NULL DEFAULT 1")
		registry["counter"] = def
	default:
		return fmt.Errorf("invalid COUNTER_SCHEMA")
	}
	// The release is independent of the enabled counter migration set.
	cfg.Storage.Peer = durable.Peer{Address: net.JoinHostPort(ip, "7000"), MaxSchema: uint32(len(def.Migrations)), Binary: "v2"}
	opts.Dir = "/data/godo-cache"
	// A restarted container inherits the emptyDir, including speculative WALs.
	if err := os.RemoveAll(opts.Dir); err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	pub, err := durable.Open(startup, cfg.Storage)
	if err != nil {
		return fmt.Errorf("storage startup: %w", err)
	}
	cancel()
	defer pub.Close()
	return superviseLease(ctx, pub.Done(), pub.LeaseDeadline, cfg.Storage.LeaseTTL, func() error {
		return listen(ctx, pub, opts, registry, creds, cfg.Storage.LeaseTTL, cfg.Diagnostics.PprofEnabled, rt.Cluster.StickyLocalPlacement)
	})
}
