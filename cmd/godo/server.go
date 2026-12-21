package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/examples/agents"
	"github.com/viethoangcr/go-durable-objects/examples/chat"
	"github.com/viethoangcr/go-durable-objects/examples/editor"
	"github.com/viethoangcr/go-durable-objects/internal/cluster"
	"github.com/viethoangcr/go-durable-objects/internal/config"
	"google.golang.org/grpc/credentials"
)

func superviseLease(ctx context.Context, done <-chan struct{}, deadline func() time.Time, ttl time.Duration, serve func() error) error {
	watch, disarm := context.WithCancel(ctx)
	defer disarm()
	go watchLease(watch, done, deadline, ttl)
	err := serve()
	// If listen won the race, exit before disarming the watchdog or running
	// any outer cleanup. A normal SIGTERM has already cancelled ctx.
	if errors.Is(err, durable.ErrFenced) && ctx.Err() == nil {
		os.Exit(1)
	}
	return err
}

// Never wait for the keeper, gRPC, logs, or a graceful shutdown here. A
// process pause stops the watchdog too: sample the clock, not the timer value.
func watchLease(ctx context.Context, done <-chan struct{}, deadline func() time.Time, ttl time.Duration) {
	last := time.Now()
	for {
		until := deadline()
		alarm := time.After(time.Until(until))
		now := time.Now()
		// Check after arming too: we may have paused during timer setup.
		if now.Sub(last) >= 3*ttl {
			break
		}
		if !now.Before(until) {
			if now.Before(deadline()) {
				continue
			}
			break
		}
		last = now
		select {
		case <-ctx.Done():
			return
		case <-done:
		case <-alarm:
			continue // a successful renewal may have advanced the deadline
		}
		break
	}
	if ctx.Err() == nil {
		os.Exit(1)
	}
}

func buildPublicMux(api http.Handler) *http.ServeMux {
	public := http.NewServeMux()
	public.Handle("GET /chat/", http.StripPrefix("/chat", http.FileServerFS(chat.Files)))
	public.Handle("GET /editor/", http.StripPrefix("/editor", http.FileServerFS(editor.Files)))
	public.Handle("/", api)
	return public
}

func buildHealthMux(ctx context.Context, ready func() bool, pprofEnabled bool) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	if pprofEnabled {
		mux.HandleFunc("GET /debug/pprof/", pprof.Index)
		mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	}
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		if ctx.Err() != nil || !ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	return mux
}

func listen(ctx context.Context, pub actor.Publisher, opts actor.Options, registry actor.Registry, creds credentials.TransportCredentials, ttl time.Duration, pprofEnabled, stickyLocal bool) error {
	var invoke agents.Invoke
	p, persistent := pub.(*durable.Publisher)
	if !persistent || registry["counter"].Alarm != nil {
		registry[agents.Namespace] = agents.Definition(func(ctx context.Context, req *actor.Request) (*actor.Response, error) {
			return invoke(ctx, req)
		}, persistent)
	}
	m, err := actor.NewManager(registry, pub, opts)
	if err != nil {
		return err
	}
	defer m.Close()
	invoke = m.Invoke
	api := actor.Server{Manager: m}
	var fenced <-chan struct{}
	if p != nil {
		fenced = p.Done()
	}
	errs := make(chan error, 4)
	var router *cluster.Router
	var alarmRouter durable.AlarmRouter
	health := ":7000"
	if creds != nil {
		startup, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		router, err = cluster.New(startup, p, m, registry, creds, ttl)
		if err != nil {
			return err
		}
		defer router.Close()
		router.SetLocalFirstColdPlacement(stickyLocal)
		alarmRouter = router
		p.SetGCOwner(router.OwnsGC)
		api.Route = router.Invoke
		invoke = router.Invoke
		api.RouteStream = router.Stream
		health = ":7001"
		peers := router.Server()
		defer peers.Stop()
		l, err := net.Listen("tcp", ":7000")
		if err != nil {
			return err
		}
		go func() { errs <- peers.Serve(l) }()
		log.Printf("peer %s %s schema=%d", p.Self().Node, p.Self().Address, p.Self().MaxSchema)
	}
	if p != nil {
		run, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.RunAlarms(run, m, registry, alarmRouter)
		}()
		defer func() { stop(); <-done }()
	}
	rpc := api.GRPC()
	host := "127.0.0.1"
	if opts.Dir != "" {
		host = ""
	}
	listener, err := net.Listen("tcp", host+":9090")
	if err != nil {
		return err
	}
	defer rpc.Stop()
	web := &http.Server{Addr: host + ":8080", Handler: buildPublicMux(api.HTTP()), ReadTimeout: 10 * time.Second, WriteTimeout: 35 * time.Second}
	defer web.Close()
	httpListener, err := net.Listen("tcp", web.Addr)
	if err != nil {
		return err
	}
	log.Printf("HTTP %s, gRPC %s", web.Addr, listener.Addr())
	go func() { errs <- web.Serve(httpListener) }()
	go func() { errs <- rpc.Serve(listener) }()
	if opts.Dir != "" {
		probe := &http.Server{Addr: health, Handler: buildHealthMux(ctx, p.Ready, pprofEnabled), ReadHeaderTimeout: 2 * time.Second}
		defer probe.Close()
		go func() { errs <- probe.ListenAndServe() }()
	}
	select {
	case <-ctx.Done():
		if router != nil {
			// Immediately cordon so peers exclude this pod from new cold
			// placements and handoffs during the 15s endpoint-removal wait.
			cordonCtx, cordonCancel := context.WithTimeout(context.Background(), 3*time.Second)
			router.Cordon(cordonCtx)
			cordonCancel()
			// Let endpoint removal propagate while continuing to serve.
			select {
			case <-time.After(15 * time.Second):
			case <-fenced:
				return durable.ErrFenced
			}
		}
		drain, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		// Keep serving peer unary calls until public calls and staggered
		// stream closes finish. Announcing earlier strands live owners
		// behind the drain fence for the entire stream-close window.
		m.DrainStreams(drain, 5*time.Second)
		done := make(chan struct{})
		go func() {
			rpc.GracefulStop()
			close(done)
		}()
		web.Shutdown(drain)
		select {
		case <-done:
		case <-drain.Done():
			rpc.Stop()
		}
		if router != nil {
			handoff, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			drainErr := router.DrainErr(handoff)
			if err := p.AnnounceDrain(handoff, true); err != nil {
				log.Printf("deregister: %v", err)
			}
			if drainErr != nil {
				return fmt.Errorf("drain failed: %w", drainErr)
			}
		} else if err := m.DrainErr(nil); err != nil {
			return fmt.Errorf("drain failed: %w", err)
		}
		return nil
	case <-fenced:
		return durable.ErrFenced
	case err := <-errs:
		return fmt.Errorf("serve: %w", err)
	}
}

func storeConfig(cfg config.Config, rt config.Runtime, peer durable.Peer) durable.Config {
	sc := config.LoadStore(cfg.Bucket)
	maxRestores := 32
	if rt.Eviction.MaxConcurrentRestores > 0 {
		maxRestores = min(rt.Eviction.MaxConcurrentRestores, 256)
	}
	store := durable.StoreConfig{
		Scheme:             sc.Scheme,
		Endpoint:           sc.Endpoint,
		Region:             sc.Region,
		Bucket:             sc.Bucket,
		Prefix:             sc.Prefix,
		Account:            sc.Account,
		AccessKeyID:        sc.AccessKeyID,
		SecretAccessKey:    sc.SecretAccessKey,
		SessionToken:       sc.SessionToken,
		BearerToken:        sc.BearerToken,
		VirtualHostedStyle: sc.VirtualHostedStyle,
	}
	format := durable.FormatConfig{
		EnablePITR:       rt.Storage.PITREnabled,
		EnableJournal:    rt.Storage.JournalEnabled,
		EnableInline:     rt.Storage.JournalInline,
		IdleConfirmDelay: rt.Storage.JournalIdleConfirm,
	}
	alarms := durable.AlarmConfig{
		Shards:         rt.Alarms.Shards,
		RepairInterval: rt.Alarms.RepairInterval,
	}
	limits := durable.ConcurrencyConfig{
		MaxUploads:  rt.Storage.MaxConcurrentUploads,
		MaxRestores: maxRestores,
	}
	compaction := durable.CompactionConfig{
		Ratio:      cfg.CompactionRatio,
		MinBytes:   rt.Storage.CompactionMinBytes,
		MinObjects: rt.Storage.CompactionMinObjects,
		ShareCAS:   rt.Storage.CompactionShareCAS,
	}
	return durable.Config{
		Store:      store,
		Peer:       peer,
		LeaseTTL:   cfg.LeaseTTL,
		Compaction: compaction,
		Format:     format,
		Alarms:     alarms,
		Limits:     limits,
	}
}
