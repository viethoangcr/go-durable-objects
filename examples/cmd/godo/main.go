// Command godo serves example actors backed by R2, S3, Azure Blob or volatile local storage.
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
	"runtime/debug"
	"syscall"
	"time"

	"github.com/viethoangcr/go-durable-objects"
)

// serverEnvHelp describes the variables that this command reads itself.
const serverEnvHelp = `
=== Example server ===

The health listener needs -pod: :7000 for one replica, :7001 with POD_IP.

POD_IP
  default: "" | range: IPv4/IPv6
  meaning: With -pod, enables multi-replica peer routing over mTLS gRPC on :7000 and moves health/metrics to :7001.
  tuning:  Populate via Kubernetes Downward API status.podIP in multi-replica deployments.

COUNTER_SCHEMA
  default: 1 | range: 1 | 2
  meaning: Example counter namespace schema version used for rolling-upgrade testing.
  tuning:  Leave unset/1 outside schema-upgrade drills.

OTEL_SERVICE_NAME
  default: (unset) | range: string
  meaning: Optional OpenTelemetry service name for OTLP/HTTP trace export.
  tuning:  Pair with OTEL_EXPORTER_OTLP_ENDPOINT or OTEL_EXPORTER_OTLP_TRACES_ENDPOINT.

OTEL_EXPORTER_OTLP_ENDPOINT
  default: (unset) | range: HTTP(S) URL
  meaning: Optional OTLP/HTTP collector base URL for trace export.
  tuning:  Use OTEL_TRACES_SAMPLER / OTEL_TRACES_SAMPLER_ARG to bound tracing overhead on high-RPS pods.

OTEL_EXPORTER_OTLP_TRACES_ENDPOINT
  default: (unset) | range: HTTP(S) URL
  meaning: Optional OTLP/HTTP traces-specific endpoint override.
  tuning:  Overrides OTEL_EXPORTER_OTLP_ENDPOINT when exporting traces to a dedicated path.
`

// version is set by the Dockerfile.
var version = "dev"

// buildVersion falls back to the commit version that Go records in a build from
// a checkout.
func buildVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok && version == "dev" && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return version
}

func main() {
	local := flag.Bool("local", false, "development only: lose all state at process exit")
	pod := flag.Bool("pod", false, "serve on all interfaces; own /data/godo-cache on a private emptyDir")
	showVersion := flag.Bool("version", false, "print version and exit")
	helpConfig := flag.Bool("help-config", false, "print all configuration environment variables with meaning and tuning guidance, then exit")
	flag.Parse()
	if *showVersion {
		fmt.Println(buildVersion())
		return
	}
	if *helpConfig {
		fmt.Print(godo.EnvHelp(), serverEnvHelp)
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
	if p := app.Peer(); p.Address != "" {
		log.Printf("peer %s %s schema=%d", p.Node, p.Address, p.MaxSchema)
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
	shutdown, err := configureTelemetry(ctx)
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
	appCfg, err := godo.ConfigFromEnv()
	if err != nil {
		return err
	}
	counterSchema := ""
	if pod {
		appCfg.Actor.Dir = "/data/godo-cache"
		appCfg.Server.CleanOwnedCacheDir = true
		appCfg.Server.HTTPAddr = ":8080"
		appCfg.Server.GRPCAddr = ":9090"
		appCfg.Server.HealthAddr = ":7000"
	}
	if pod && os.Getenv("POD_IP") != "" {
		ip := os.Getenv("POD_IP")
		if net.ParseIP(ip) == nil {
			return fmt.Errorf("invalid POD_IP")
		}
		counterSchema = os.Getenv("COUNTER_SCHEMA")
		appCfg.Cluster.Enabled = true
		appCfg.Cluster.AdvertiseAddr = net.JoinHostPort(ip, "7000")
		appCfg.Cluster.PeerAddr = ":7000"
		appCfg.Cluster.PeerTLSDir = "/peer"
		appCfg.Cluster.BinaryVersion = "v3"
		appCfg.Cluster.DrainCordonDelay = 15 * time.Second
		appCfg.Server.HealthAddr = ":7001"
		appCfg.Server.ShutdownTimeout = 50 * time.Second
		appCfg.Server.OnLeaseLoss = func() {
			if ctx.Err() == nil {
				os.Exit(1)
			}
		}
	}
	app, err := newDemoApp(appCfg, counterSchema)
	if err != nil {
		return err
	}
	return runApp(ctx, app)
}
