package godo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/cluster"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	"github.com/viethoangcr/go-durable-objects/internal/version"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

var (
	// ErrAlreadyStarted is returned when registering namespaces or calling Start
	// after an App has already started.
	ErrAlreadyStarted = errors.New("godo app already started")
	// ErrNotStarted is returned when invoking actors before Start succeeds.
	ErrNotStarted = errors.New("godo app not started")
	// ErrClosed is returned when starting or registering after shutdown begins.
	ErrClosed = errors.New("godo app is shutting down or closed")
	// ErrDuplicateNamespace is returned when registering a namespace more than once.
	ErrDuplicateNamespace = errors.New("duplicate actor namespace")
)

// App hosts a custom actor.Registry with validated configuration, optional
// managed HTTP/gRPC/health listeners, lease-loss monitoring, and graceful drain.
type App struct {
	cfg      Config
	registry actor.Registry

	mu           sync.Mutex
	startCancel  context.CancelFunc
	startDone    chan struct{}
	started      bool
	shuttingDown atomic.Bool

	pub         actor.Publisher
	durablePub  *durable.Publisher
	manager     *actor.Manager
	router      *cluster.Router
	api         actor.Server
	tel         *telemetry.Telemetry
	httpHandler http.Handler
	httpSrv     *http.Server
	grpcSrv     *grpc.Server
	peerSrv     *grpc.Server
	healthSrv   *http.Server
	httpAddr    string
	grpcAddr    string
	peerAddr    string
	healthAddr  string
	servers     sync.WaitGroup

	alarmCancel context.CancelFunc
	alarmDone   chan struct{}
	watchCancel context.CancelFunc
	watchDone   chan struct{}

	failed       chan struct{}
	failOnce     sync.Once
	fatalErr     error
	stopping     chan struct{}
	shutdownDone chan struct{}
	shutdownErr  error

	// pubFactory overrides durable/volatile publisher construction in unit tests.
	pubFactory func(context.Context) (actor.Publisher, error)
}

// New validates cfg and returns an empty App with no pre-registered namespaces.
func New(cfg Config) (*App, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.applyDefaults()
	cfg.WriteBehindWindows = maps.Clone(cfg.WriteBehindWindows)
	return &App{
		cfg:          cfg,
		registry:     make(actor.Registry),
		failed:       make(chan struct{}),
		stopping:     make(chan struct{}),
		shutdownDone: make(chan struct{}),
	}, nil
}

// Start validates write-behind settings, opens storage, initializes the actor
// manager, starts optional alarm workers and listeners, and begins watching for
// lease loss. Any startup failure cleans up partially created resources.
// Use Wait to observe failures after startup and Shutdown to release resources.
func (a *App) Start(ctx context.Context) (retErr error) {
	a.mu.Lock()
	if a.shuttingDown.Load() {
		a.mu.Unlock()
		return ErrClosed
	}
	if a.startDone != nil || a.started {
		a.mu.Unlock()
		return ErrAlreadyStarted
	}
	ctx, cancelStart := context.WithCancel(ctx)
	a.startCancel = cancelStart
	a.startDone = make(chan struct{})
	reg := maps.Clone(a.registry)
	a.mu.Unlock()

	var closers []func()
	defer func() {
		cancelStart()
		if retErr != nil {
			for _, closer := range slices.Backward(closers) {
				closer()
			}
		}
		a.mu.Lock()
		close(a.startDone)
		a.startDone = nil
		a.startCancel = nil
		a.mu.Unlock()
	}()

	if err := ctx.Err(); err != nil {
		return err
	}
	for ns, window := range a.cfg.WriteBehindWindows {
		def, ok := reg[ns]
		if !ok {
			return fmt.Errorf("unknown namespace %q in write-behind windows", ns)
		}
		def.WriteBehindWindow = window
		reg[ns] = def
	}

	if a.cfg.Server.CleanOwnedCacheDir && a.cfg.Actor.Dir != "" {
		if err := os.RemoveAll(a.cfg.Actor.Dir); err != nil {
			return fmt.Errorf("clean cache dir: %w", err)
		}
	}
	tel, err := telemetry.New(telemetry.Options(a.cfg.Diagnostics.observability()))
	if err != nil {
		return fmt.Errorf("register metrics: %w", err)
	}
	var peerCreds credentials.TransportCredentials
	storageCfg := a.cfg.Storage
	if a.cfg.Cluster.Enabled {
		if len(reg) == 0 {
			return errors.New("cluster mode requires at least one registered namespace")
		}
		creds, credErr := cluster.Credentials(a.cfg.Cluster.PeerTLSDir)
		if credErr != nil {
			return fmt.Errorf("peer credentials: %w", credErr)
		}
		peerCreds = creds
		schemas := durable.RegistrySchemas(reg)
		binary := a.cfg.Cluster.BinaryVersion
		if binary == "" {
			binary = version.String()
		}
		storageCfg.Peer = durable.Peer{
			Address:    a.cfg.Cluster.AdvertiseAddr,
			MaxSchema:  maxSchema(schemas),
			Binary:     binary,
			Namespaces: schemas,
		}
	}

	var pub actor.Publisher
	if a.pubFactory != nil {
		pub, err = a.pubFactory(ctx)
	} else if a.cfg.Volatile {
		pub = actor.NewVolatile(a.cfg.VolatileBudget)
	} else {
		startup, cancel := context.WithTimeout(ctx, a.cfg.Server.StartupTimeout)
		defer cancel()
		dp, openErr := durable.Open(startup, storageCfg)
		if openErr != nil {
			return fmt.Errorf("storage startup: %w", openErr)
		}
		cancel()
		pub = dp
	}
	if err != nil {
		return err
	}
	dp, _ := pub.(*durable.Publisher)
	if dp != nil {
		closers = append(closers, func() { dp.Close() })
	}

	mgr, err := actor.NewManager(reg, pub, a.cfg.Actor)
	if err != nil {
		return err
	}
	closers = append(closers, mgr.Close)

	api := actor.Server{Manager: mgr, Auth: a.cfg.Auth, RequestTimeout: a.cfg.Server.RequestTimeout}
	var router *cluster.Router
	var alarmRouter durable.AlarmRouter
	if a.cfg.Cluster.Enabled {
		discoverCtx, cancel := context.WithTimeout(ctx, a.cfg.Cluster.DiscoveryTimeout)
		defer cancel()
		r, rErr := cluster.New(discoverCtx, dp, mgr, reg, peerCreds, dp.LeaseTTL(), tel)
		if rErr != nil {
			return fmt.Errorf("cluster discovery: %w", rErr)
		}
		cancel()
		router = r
		closers = append(closers, router.Close)
		router.SetLocalFirstColdPlacement(a.cfg.Cluster.StickyLocalPlacement)
		dp.SetGCOwner(router.OwnsGC)
		api.Route = router.Invoke
		api.RouteStream = router.Stream
		alarmRouter = router
	}
	handler := api.HTTP()
	if a.cfg.Server.HTTPWrap != nil {
		handler = a.cfg.Server.HTTPWrap(handler)
	}

	// Bind every socket before handing any listener to Serve. Failed startups
	// leave pre-bound listeners open for the caller to reuse.
	bind := func(listener net.Listener, addr string) (net.Listener, error) {
		if listener != nil || addr == "" {
			return listener, nil
		}
		var config net.ListenConfig
		ln, err := config.Listen(ctx, "tcp", addr)
		if err == nil {
			closers = append(closers, func() { _ = ln.Close() })
		}
		return ln, err
	}
	var peerLn net.Listener
	if router != nil {
		peerLn, err = bind(a.cfg.Cluster.PeerListener, a.cfg.Cluster.PeerAddr)
		if err != nil {
			return fmt.Errorf("listen peer: %w", err)
		}
	}
	grpcLn, err := bind(a.cfg.Server.GRPCListener, a.cfg.Server.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	httpLn, err := bind(a.cfg.Server.HTTPListener, a.cfg.Server.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen HTTP: %w", err)
	}
	healthLn, err := bind(a.cfg.Server.HealthListener, a.cfg.Server.HealthAddr)
	if err != nil {
		return fmt.Errorf("listen health: %w", err)
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	a.pub = pub
	a.durablePub = dp
	a.manager = mgr
	a.router = router
	a.api = api
	a.tel = tel
	a.httpHandler = handler
	a.started = true

	if router != nil && peerLn != nil {
		a.peerSrv = router.Server()
		a.peerAddr = peerLn.Addr().String()
		a.servers.Go(func() {
			if err := a.peerSrv.Serve(peerLn); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				a.fail(fmt.Errorf("serve peer: %w", err))
			}
		})
	}

	if grpcLn != nil {
		opts := append(slices.Clone(a.cfg.Server.GRPCOptions), api.GRPCOptions()...)
		if a.cfg.Server.ClientTLS != nil {
			opts = append(opts, grpc.Creds(credentials.NewTLS(a.cfg.Server.ClientTLS)))
		}
		a.grpcSrv = grpc.NewServer(opts...)
		api.RegisterGRPC(a.grpcSrv)
		a.grpcAddr = grpcLn.Addr().String()
		a.servers.Go(func() {
			if err := a.grpcSrv.Serve(grpcLn); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				a.fail(fmt.Errorf("serve gRPC: %w", err))
			}
		})
	}

	if httpLn != nil {
		a.httpSrv = &http.Server{
			Handler:      handler,
			TLSConfig:    a.cfg.Server.ClientTLS.Clone(),
			ReadTimeout:  a.cfg.Server.ReadTimeout,
			WriteTimeout: a.cfg.Server.WriteTimeout,
			ErrorLog:     slog.NewLogLogger(tel.Log().Handler(), slog.LevelWarn),
		}
		a.httpAddr = httpLn.Addr().String()
		a.servers.Go(func() { a.serveHTTP(a.httpSrv, httpLn, "HTTP") })
	}

	if healthLn != nil {
		a.healthSrv = &http.Server{
			Handler:           a.healthMux(),
			ReadHeaderTimeout: 2 * time.Second,
			ErrorLog:          slog.NewLogLogger(tel.Log().Handler(), slog.LevelWarn),
		}
		a.healthAddr = healthLn.Addr().String()
		a.servers.Go(func() { a.serveHTTP(a.healthSrv, healthLn, "health") })
	}

	if dp != nil && a.cfg.Alarms.Enabled {
		alarmCtx, cancel := context.WithCancel(context.Background())
		a.alarmDone = make(chan struct{})
		a.alarmCancel = cancel
		go func() {
			defer close(a.alarmDone)
			dp.RunAlarms(alarmCtx, mgr, reg, alarmRouter)
		}()
	}

	if dp != nil {
		watchCtx, cancel := context.WithCancel(context.Background())
		a.watchDone = make(chan struct{})
		a.watchCancel = cancel
		go func() {
			defer close(a.watchDone)
			a.watchLease(watchCtx, dp.Done(), dp.LeaseDeadline, dp.LeaseTTL())
		}()
	} else if done := doneChannel(pub); done != nil {
		watchCtx, cancel := context.WithCancel(context.Background())
		a.watchDone = make(chan struct{})
		a.watchCancel = cancel
		go func() {
			defer close(a.watchDone)
			select {
			case <-watchCtx.Done():
			case <-done:
				a.fail(durable.ErrFenced)
				if fn := a.cfg.Server.OnLeaseLoss; fn != nil {
					go fn()
				}
			}
		}()
	}

	return nil
}

func (a *App) fail(err error) {
	a.failOnce.Do(func() {
		a.fatalErr = err
		close(a.failed)
	})
}

func (a *App) failure() error {
	select {
	case <-a.failed:
		return a.fatalErr
	default:
		return nil
	}
}

func doneChannel(pub actor.Publisher) <-chan struct{} {
	if p, ok := pub.(interface{ Done() <-chan struct{} }); ok {
		return p.Done()
	}
	return nil
}

// Run starts the App if not already started, blocks until ctx is canceled or a
// fatal error (such as lease loss or listener failure) occurs, or Shutdown
// begins. It waits for cleanup up to ServerOptions.ShutdownTimeout. If that
// expires, actors are still draining: call Shutdown again before exiting the
// process.
func (a *App) Run(ctx context.Context) error {
	a.mu.Lock()
	already := a.started
	a.mu.Unlock()
	if !already {
		if err := a.Start(ctx); err != nil {
			return err
		}
	}
	select {
	case <-ctx.Done():
	case <-a.failed:
	case <-a.stopping:
	}
	drainCtx, cancel := context.WithTimeout(context.Background(), a.cfg.Server.ShutdownTimeout)
	defer cancel()
	shutdownErr := a.Shutdown(drainCtx)
	return errors.Join(a.failure(), shutdownErr)
}

// Wait waits for a fatal error, completed shutdown, or ctx cancellation. It
// returns ErrNotStarted before a successful Start. The first fatal error is
// available to every waiter. Wait does not start or shut down the App.
func (a *App) Wait(ctx context.Context) error {
	a.mu.Lock()
	started := a.started
	a.mu.Unlock()
	if !started {
		return ErrNotStarted
	}
	var err error
	select {
	case <-a.failed:
	case <-a.shutdownDone:
		err = a.shutdownErr
	case <-ctx.Done():
		err = ctx.Err()
	}
	if fatal := a.failure(); fatal != nil {
		return fatal
	}
	return err
}

// Invoke dispatches a direct in-process actor call without going through HTTP
// or gRPC. In cluster mode it routes through the cluster router to the owner.
// The caller is trusted: Config.Auth does not apply.
func (a *App) Invoke(ctx context.Context, req *actor.Request) (_ *actor.Response, err error) {
	a.mu.Lock()
	mgr := a.manager
	router := a.router
	tel := a.tel
	started := a.started
	a.mu.Unlock()
	if !started || mgr == nil {
		return nil, ErrNotStarted
	}
	if a.shuttingDown.Load() || a.failure() != nil {
		return nil, actor.ErrUnavailable
	}
	ctx, done := tel.Start(ctx, "invoke")
	defer func() { done(err) }()
	if router != nil {
		return router.Invoke(ctx, req)
	}
	return mgr.Invoke(ctx, req)
}

// Sync flushes any buffered provisional write-behind mutations for key through
// the durable CAS output gate. In cluster mode it routes to the current warm
// owner. It returns nil with zero storage calls when key is clean or idle, and
// actor.ErrInvalid on ephemeral namespaces.
func (a *App) Sync(ctx context.Context, key actor.Key) error {
	a.mu.Lock()
	mgr := a.manager
	router := a.router
	started := a.started
	a.mu.Unlock()
	if !started || mgr == nil {
		return ErrNotStarted
	}
	if a.shuttingDown.Load() || a.failure() != nil {
		return actor.ErrUnavailable
	}
	if router != nil {
		return router.SyncActor(ctx, key)
	}
	return mgr.Sync(ctx, key)
}

// BroadcastEphemeral dispatches a zero-sequence frame directly to currently
// connected local subscribers of key without touching SQLite or object storage.
func (a *App) BroadcastEphemeral(key actor.Key, tag, kind string, payload []byte) error {
	a.mu.Lock()
	mgr := a.manager
	started := a.started
	a.mu.Unlock()
	if !started || mgr == nil {
		return ErrNotStarted
	}
	if a.shuttingDown.Load() || a.failure() != nil {
		return actor.ErrUnavailable
	}
	return mgr.BroadcastEphemeral(key, tag, kind, payload)
}

// HTTPHandler returns the actor HTTP/WebSocket handler (wrapped by
// ServerOptions.HTTPWrap when set). It returns nil before Start succeeds.
func (a *App) HTTPHandler() http.Handler {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.httpHandler
}

// GRPCOptions returns the configured message size limits for a caller-owned gRPC
// server. It returns ErrNotStarted before Start succeeds.
func (a *App) GRPCOptions() ([]grpc.ServerOption, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.started {
		return nil, ErrNotStarted
	}
	return a.api.GRPCOptions(), nil
}

// RegisterGRPC adds ActorService to a caller-owned gRPC server before it
// serves. The caller stops that server, after Shutdown has drained the streams.
// It returns ErrNotStarted before Start succeeds.
func (a *App) RegisterGRPC(r grpc.ServiceRegistrar) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.started {
		return ErrNotStarted
	}
	a.api.RegisterGRPC(r)
	return nil
}

// Ready reports whether the App is started, has no fatal error, is not shutting
// down, and is backed by a ready publisher in durable mode.
func (a *App) Ready() bool {
	a.mu.Lock()
	started := a.started
	dp := a.durablePub
	a.mu.Unlock()
	if !started || a.shuttingDown.Load() || a.failure() != nil {
		return false
	}
	if dp != nil {
		return dp.Ready()
	}
	return true
}

// Shutdown cancels active startup or stops the running App. The first call
// starts cleanup and supplies the deadline for graceful listener shutdown.
// If a caller's context expires, Shutdown returns its error while the App
// continues draining admitted turns before closing storage. Call again to
// wait for the final result. Shutdown before any Start attempt is a no-op.
func (a *App) Shutdown(ctx context.Context) error {
	a.mu.Lock()
	if !a.shuttingDown.Load() && !a.started && a.startDone == nil {
		a.mu.Unlock()
		return nil
	}
	if !a.shuttingDown.Load() {
		a.shuttingDown.Store(true)
		if a.startCancel != nil {
			a.startCancel()
		}
		close(a.stopping)
		go a.shutdown(ctx, a.startDone)
	}
	a.mu.Unlock()
	select {
	case <-a.shutdownDone:
		return a.shutdownErr
	default:
	}
	select {
	case <-a.shutdownDone:
		return a.shutdownErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *App) stopLeaseWatch() {
	if a.watchCancel != nil {
		a.watchCancel()
		<-a.watchDone
	}
}

func (a *App) shutdown(ctx context.Context, startDone <-chan struct{}) {
	defer close(a.shutdownDone)
	if startDone != nil {
		<-startDone
	}
	if !a.started {
		a.shutdownErr = ctx.Err()
		return
	}
	if a.router != nil && a.failure() == nil {
		cordonCtx, cordonCancel := context.WithTimeout(context.Background(), 3*time.Second)
		a.router.Cordon(cordonCtx)
		cordonCancel()
		if a.cfg.Cluster.DrainCordonDelay > 0 {
			timer := time.NewTimer(a.cfg.Cluster.DrainCordonDelay)
			select {
			case <-timer.C:
			case <-a.failed:
				timer.Stop()
			}
		}
	}
	if a.alarmCancel != nil {
		a.alarmCancel()
	}
	a.manager.DrainStreams(ctx, a.cfg.Server.StreamDrainWindow)
	serverErr := a.shutdownServers(ctx)
	if a.alarmDone != nil {
		<-a.alarmDone
	}
	// This goroutine owns cleanup even if a waiter times out. Closing the
	// publisher before DrainErr returns can interrupt admitted publications.
	var drainErr error
	if a.router != nil {
		handoffCtx, cancel := context.WithTimeout(context.Background(), a.cfg.Cluster.HandoffTimeout)
		drainErr = a.router.DrainErr(handoffCtx)
		// Stop the local lease watchdog before intentionally fencing the
		// stopped heartbeat. AnnounceDrain(true) closes Publisher.Done();
		// letting the still-active watcher observe that closure misreports
		// a clean shutdown as lease loss and fires OnLeaseLoss.
		a.stopLeaseWatch()
		_ = a.durablePub.AnnounceDrain(handoffCtx, true)
		cancel()
		if a.peerSrv != nil {
			a.peerSrv.Stop()
		}
		a.router.Close()
		a.servers.Wait()
	} else {
		drainErr = a.manager.DrainErr(nil)
	}
	if drainErr != nil {
		drainErr = fmt.Errorf("drain failed: %w", drainErr)
	}
	a.stopLeaseWatch()
	if a.durablePub != nil {
		a.durablePub.Close()
	}
	if err := ctx.Err(); err != nil && !errors.Is(serverErr, err) {
		serverErr = errors.Join(serverErr, err)
	}
	a.shutdownErr = errors.Join(serverErr, drainErr)
}
