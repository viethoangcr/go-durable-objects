// Command godo serves example actors backed by R2 or volatile local storage.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/cluster"
	"github.com/viethoangcr/go-durable-objects/internal/config"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	"github.com/viethoangcr/go-durable-objects/internal/version"
	"google.golang.org/grpc/credentials"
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

func actorOptions(cfg config.Config, rt config.Runtime) actor.Options {
	cache := actor.CacheOptions{
		MaxActors:           rt.Actor.MaxActorsPerPod,
		MaxOpenDBs:          cfg.MaxOpenDBsPerPod,
		IdleDBClose:         cfg.IdleDBCloseDelay,
		IdleEvict:           rt.Actor.IdleEvictDelay,
		DiskHigh:            rt.Actor.DiskHighBytes,
		DiskLow:             rt.Actor.DiskLowBytes,
		GrowthReserveBytes:  rt.Actor.GrowthReserveBytes,
		RestoreReserveBytes: rt.Actor.RestoreReserveBytes,
	}
	admission := actor.AdmissionOptions{
		MaxRequests:       rt.Actor.MaxRequestsPerActor,
		MaxStreams:        rt.Actor.MaxStreamsPerPod,
		MaxTotalBytes:     rt.Actor.MaxTotalPendingBytes,
		MaxWait:           rt.Actor.MaxWait,
		MaxPendingAge:     rt.Actor.MaxPendingAge,
		ActivationTimeout: rt.Actor.ActivationTimeout,
	}
	durability := actor.DurabilityOptions{
		OpenFresh:         rt.Actor.OpenFresh,
		LeaseBoundedReads: rt.Actor.LeaseBoundedReads,
		MaxDirtyActors:    rt.Actor.MaxDirtyActorsPerPod,
	}
	eviction := actor.EvictionConfig{
		Policy:                rt.Eviction.Policy,
		MaxConcurrentRestores: rt.Eviction.MaxConcurrentRestores,
		MemLowPct:             rt.Eviction.Mem.Low,
		MemHighPct:            rt.Eviction.Mem.High,
		FDLowPct:              rt.Eviction.FD.Low,
		FDHighPct:             rt.Eviction.FD.High,
		DiskLowPct:            rt.Eviction.Disk.Low,
		DiskHighPct:           rt.Eviction.Disk.High,
		SampleK:               rt.Eviction.SampleK,
		AbundantEvictAge:      rt.Eviction.AbundantEvictAge,
	}
	return actor.Options{
		BucketPrefix: cfg.Bucket.Prefix,
		GroupWindow:  cfg.GroupCommitWindow,
		Cache:        cache,
		Admission:    admission,
		Durability:   durability,
		Eviction:     eviction,
	}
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
		if err := config.RejectDurableEnvInLocal(); err != nil {
			return err
		}
		log.Print("VOLATILE development server: all state lost on exit")
		return listen(ctx, actor.NewVolatile(128<<20), actor.Options{GroupWindow: 2 * time.Millisecond}, counter(), nil, 0, false, false)
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	rt, err := config.LoadRuntime()
	if err != nil {
		return err
	}
	if err := rt.ValidateWith(cfg); err != nil {
		return err
	}
	opts := actorOptions(cfg, rt)
	registry := counter()
	if rt.Alarms.Enabled {
		enableAlarms(registry)
	}
	if err := applyWriteBehind(registry, rt.Actor.WriteBehindWindows); err != nil {
		return err
	}
	var peer durable.Peer
	var creds credentials.TransportCredentials
	if pod {
		if ip := os.Getenv("POD_IP"); ip != "" {
			if net.ParseIP(ip) == nil {
				return fmt.Errorf("invalid POD_IP")
			}
			creds, err = cluster.Credentials("/peer")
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
			peer = durable.Peer{Address: net.JoinHostPort(ip, "7000"), MaxSchema: uint32(len(def.Migrations)), Binary: "v2"}
		}
		opts.Dir = "/data/godo-cache"
		// A restarted container inherits the emptyDir, including speculative WALs.
		if err := os.RemoveAll(opts.Dir); err != nil {
			return err
		}
	}
	startup, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	pub, err := durable.Open(startup, storeConfig(cfg, rt, peer))
	if err != nil {
		return fmt.Errorf("storage startup: %w", err)
	}
	cancel()
	defer pub.Close()
	if creds == nil {
		return listen(ctx, pub, opts, registry, nil, cfg.LeaseTTL, rt.Diagnostics.PprofEnabled, rt.Cluster.StickyLocalPlacement)
	}
	return superviseLease(ctx, pub.Done(), pub.LeaseDeadline, cfg.LeaseTTL, func() error {
		return listen(ctx, pub, opts, registry, creds, cfg.LeaseTTL, rt.Diagnostics.PprofEnabled, rt.Cluster.StickyLocalPlacement)
	})
}
