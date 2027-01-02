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
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	"github.com/viethoangcr/go-durable-objects/internal/version"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

var (
	// ErrAlreadyStarted is returned when registering namespaces or calling Start
	// after an App has already started.
	ErrAlreadyStarted = errors.New("godo: app already started")
	// ErrNotStarted is returned when invoking actors before Start succeeds.
	ErrNotStarted = errors.New("godo: app not started")
	// ErrClosed is returned when starting or registering after shutdown begins.
	ErrClosed = errors.New("godo: app is shutting down or closed")
	// ErrDuplicateNamespace is returned when registering a namespace more than once.
	ErrDuplicateNamespace = errors.New("godo: duplicate namespace")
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

	alarms *worker
	watch  *worker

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

// Start validates write-behind settings, dry-runs migrations, opens storage, initializes the actor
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
	rt, err := a.buildRuntime(ctx, reg, &closers)
	if err != nil {
		return err
	}
	lns, err := a.bindListeners(ctx, rt.router != nil, &closers)
	if err != nil {
		return err
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	a.serveLocked(rt, lns)
	return nil
}

// appRuntime is what Start builds before it binds and serves.
type appRuntime struct {
	reg     actor.Registry
	pub     actor.Publisher
	dp      *durable.Publisher
	mgr     *actor.Manager
	router  *cluster.Router
	api     actor.Server
	tel     *telemetry.Telemetry
	handler http.Handler
}

// buildRuntime opens everything behind the listeners. It adds what it acquires
// to closers, which the caller runs in reverse order if Start fails.
func (a *App) buildRuntime(ctx context.Context, reg actor.Registry, closers *[]func()) (appRuntime, error) {
	var none appRuntime
	for ns, window := range a.cfg.WriteBehindWindows {
		def, ok := reg[ns]
		if !ok {
			return none, fmt.Errorf("unknown namespace %q in write-behind windows", ns)
		}
		def.WriteBehindWindow = window
		reg[ns] = def
	}

	if a.cfg.Server.CleanOwnedCacheDir && a.cfg.Actor.Dir != "" {
		if err := os.RemoveAll(a.cfg.Actor.Dir); err != nil {
			return none, fmt.Errorf("clean cache dir: %w", err)
		}
	}
	dryRunCtx, cancel := context.WithTimeout(ctx, a.cfg.Server.StartupTimeout)
	defer cancel()
	if err := checkMigrations(dryRunCtx, reg, a.cfg.Actor); err != nil {
		return none, fmt.Errorf("migration dry run: %w", err)
	}
	tel, err := telemetry.New(telemetry.Options(a.cfg.Diagnostics.observability()))
	if err != nil {
		return none, fmt.Errorf("register metrics: %w", err)
	}
	var peerCreds credentials.TransportCredentials
	storageCfg := a.cfg.Storage
	if a.cfg.Cluster.Enabled {
		if len(reg) == 0 {
			return none, errors.New("cluster mode requires at least one registered namespace")
		}
		creds, credErr := cluster.Credentials(a.cfg.Cluster.PeerTLSDir, tel.Log())
		if credErr != nil {
			return none, fmt.Errorf("peer credentials: %w", credErr)
		}
		peerCreds = creds
		schemas := durable.RegistrySchemas(reg)
		storageCfg.Peer = a.clusterPeer(schemas)
	}

	pub, err := a.openPublisher(ctx, storageCfg)
	if err != nil {
		return none, err
	}
	dp, _ := pub.(*durable.Publisher)
	if dp != nil {
		*closers = append(*closers, func() { dp.Close() })
		check, cancel := context.WithTimeout(ctx, a.cfg.Server.StartupTimeout)
		defer cancel()
		if err := dp.CheckSchemas(check, durable.RegistrySchemas(reg)); err != nil {
			return none, fmt.Errorf("schema check: %w", err)
		}
	}

	mgr, err := actor.NewManager(reg, pub, a.cfg.Actor)
	if err != nil {
		return none, err
	}
	*closers = append(*closers, mgr.Close)

	api := actor.Server{Manager: mgr, Auth: a.cfg.Auth, RequestTimeout: a.cfg.Server.RequestTimeout}
	var router *cluster.Router
	if a.cfg.Cluster.Enabled {
		discoverCtx, cancel := context.WithTimeout(ctx, a.cfg.Cluster.DiscoveryTimeout)
		defer cancel()
		sealed := dp.Cluster(seal.Token{})
		r, rErr := cluster.New(discoverCtx, sealed, mgr, reg, peerCreds, dp.LeaseTTL(), tel)
		if rErr != nil {
			return none, fmt.Errorf("cluster discovery: %w", rErr)
		}
		cancel()
		router = r
		*closers = append(*closers, router.Close)
		router.SetLocalFirstColdPlacement(a.cfg.Cluster.StickyLocalPlacement)
		sealed.SetGCRouter(router)
		api.Route = router.Invoke
		api.RouteStream = router.Stream
	}
	handler := api.HTTP()
	if a.cfg.Server.HTTPWrap != nil {
		handler = a.cfg.Server.HTTPWrap(handler)
	}

	return appRuntime{
		reg: reg, pub: pub, dp: dp, mgr: mgr, router: router,
		api: api, tel: tel, handler: handler,
	}, nil
}

// clusterPeer constructs the durable Peer metadata advertised by this node.
// When Alarms.Enabled is false, AlarmHorizonSec is negative so lease startup
// omits it on the wire and alarm-scanning peers clamp scans to 5m.
func (a *App) clusterPeer(schemas map[string]durable.NamespaceSchema) durable.Peer {
	binary := a.cfg.Cluster.BinaryVersion
	if binary == "" {
		binary = version.String()
	}
	alarmHorizonSec := -1
	if a.cfg.Alarms.Enabled {
		alarmHorizonSec = 0
	}
	return durable.Peer{
		Address:         a.cfg.Cluster.AdvertiseAddr,
		MaxSchema:       maxSchema(schemas),
		Binary:          binary,
		AlarmHorizonSec: alarmHorizonSec,
		Namespaces:      schemas,
	}
}

// openPublisher opens the durable or volatile publisher.
func (a *App) openPublisher(ctx context.Context, storageCfg durable.Config) (actor.Publisher, error) {
	if a.pubFactory != nil {
		return a.pubFactory(ctx)
	}
	if a.cfg.Volatile {
		return actor.NewVolatile(a.cfg.VolatileBudget), nil
	}
	startup, cancel := context.WithTimeout(ctx, a.cfg.Server.StartupTimeout)
	defer cancel()
	dp, err := durable.Open(startup, storageCfg)
	if err != nil {
		return nil, fmt.Errorf("storage startup: %w", err)
	}
	return dp, nil
}

// listeners holds the bound sockets; a disabled one is nil.
type listeners struct {
	peer, grpc, http, health net.Listener
}

// bindListeners binds the configured addresses. It adds only the sockets it
// opened to closers, so the caller's own listeners stay open.
func (a *App) bindListeners(ctx context.Context, clustered bool, closers *[]func()) (listeners, error) {
	// Bind every socket before handing any listener to Serve. Failed startups
	// leave pre-bound listeners open for the caller to reuse.
	bind := func(listener net.Listener, addr string) (net.Listener, error) {
		if listener != nil || addr == "" {
			return listener, nil
		}
		var config net.ListenConfig
		ln, err := config.Listen(ctx, "tcp", addr)
		if err == nil {
			*closers = append(*closers, func() { _ = ln.Close() })
		}
		return ln, err
	}
	var lns listeners
	var err error
	if clustered {
		lns.peer, err = bind(a.cfg.Cluster.PeerListener, a.cfg.Cluster.PeerAddr)
		if err != nil {
			return listeners{}, fmt.Errorf("listen peer: %w", err)
		}
	}
	lns.grpc, err = bind(a.cfg.Server.GRPCListener, a.cfg.Server.GRPCAddr)
	if err != nil {
		return listeners{}, fmt.Errorf("listen gRPC: %w", err)
	}
	lns.http, err = bind(a.cfg.Server.HTTPListener, a.cfg.Server.HTTPAddr)
	if err != nil {
		return listeners{}, fmt.Errorf("listen HTTP: %w", err)
	}
	lns.health, err = bind(a.cfg.Server.HealthListener, a.cfg.Server.HealthAddr)
	if err != nil {
		return listeners{}, fmt.Errorf("listen health: %w", err)
	}
	return lns, nil
}

// serveLocked publishes the runtime, serves the bound listeners and starts the
// background workers. It cannot fail. The caller holds a.mu.
func (a *App) serveLocked(rt appRuntime, lns listeners) {
	a.pub = rt.pub
	a.durablePub = rt.dp
	a.manager = rt.mgr
	a.router = rt.router
	a.api = rt.api
	a.tel = rt.tel
	a.httpHandler = rt.handler
	a.started = true

	if rt.router != nil && lns.peer != nil {
		a.peerSrv = rt.router.Server()
		a.peerAddr = lns.peer.Addr().String()
		a.servers.Go(func() {
			if err := a.peerSrv.Serve(lns.peer); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				a.fail(fmt.Errorf("serve peer: %w", err))
			}
		})
	}

	if lns.grpc != nil {
		opts := append(slices.Clone(a.cfg.Server.GRPCOptions), rt.api.GRPCOptions()...)
		if a.cfg.Server.ClientTLS != nil {
			opts = append(opts, grpc.Creds(credentials.NewTLS(a.cfg.Server.ClientTLS)))
		}
		a.grpcSrv = grpc.NewServer(opts...)
		rt.api.RegisterGRPC(a.grpcSrv)
		a.grpcAddr = lns.grpc.Addr().String()
		a.servers.Go(func() {
			if err := a.grpcSrv.Serve(lns.grpc); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				a.fail(fmt.Errorf("serve gRPC: %w", err))
			}
		})
	}

	if lns.http != nil {
		a.httpSrv = &http.Server{
			Handler:      rt.handler,
			TLSConfig:    a.cfg.Server.ClientTLS.Clone(),
			ReadTimeout:  a.cfg.Server.ReadTimeout,
			WriteTimeout: a.cfg.Server.WriteTimeout,
			ErrorLog:     slog.NewLogLogger(rt.tel.Log().Handler(), slog.LevelWarn),
		}
		a.httpAddr = lns.http.Addr().String()
		a.servers.Go(func() { a.serveHTTP(a.httpSrv, lns.http, "HTTP") })
	}

	if lns.health != nil {
		a.healthSrv = &http.Server{
			Handler:           a.healthMux(),
			ReadHeaderTimeout: 2 * time.Second,
			ErrorLog:          slog.NewLogLogger(rt.tel.Log().Handler(), slog.LevelWarn),
		}
		a.healthAddr = lns.health.Addr().String()
		a.servers.Go(func() { a.serveHTTP(a.healthSrv, lns.health, "health") })
	}

	if rt.dp != nil && a.cfg.Alarms.Enabled {
		a.alarms = startWorker(func(ctx context.Context) {
			if rt.router != nil {
				rt.dp.Cluster(seal.Token{}).RunAlarms(ctx, rt.mgr, rt.reg, rt.router)
			} else {
				rt.dp.RunAlarms(ctx, rt.mgr, rt.reg)
			}
		})
	}

	if rt.dp != nil {
		a.watch = startWorker(func(ctx context.Context) {
			a.watchLease(ctx, rt.dp.Done(), rt.dp.LeaseDeadline, rt.dp.LeaseTTL())
		})
	} else if done := doneChannel(rt.pub); done != nil {
		a.watch = startWorker(func(ctx context.Context) {
			select {
			case <-ctx.Done():
			case <-done:
				a.leaseLost()
			}
		})
	}
}

// worker is a background goroutine that stops when canceled.
type worker struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// startWorker runs run until it returns or the worker is canceled.
func startWorker(run func(context.Context)) *worker {
	ctx, cancel := context.WithCancel(context.Background())
	w := &worker{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		run(ctx)
	}()
	return w
}

// stop cancels the worker and waits for it. A nil worker is a no-op.
func (w *worker) stop() {
	if w == nil {
		return
	}
	w.cancel()
	<-w.done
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
	if p, ok := pub.(actor.LeaseWatcher); ok {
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
	a.manager.DrainStreams(ctx, a.cfg.Server.StreamDrainWindow)
	serverErr := a.shutdownServers(ctx)
	// Not before: the other nodes take the alarms over only when Drain tells them.
	a.alarms.stop()
	// This goroutine owns cleanup even if a waiter times out. Closing the
	// publisher before Drain returns can interrupt admitted publications.
	var drainErr error
	if a.router != nil {
		handoffCtx, cancel := context.WithTimeout(context.Background(), a.cfg.Cluster.HandoffTimeout)
		drainErr = a.router.Drain(handoffCtx)
		// Stop the local lease watchdog before intentionally fencing the
		// stopped heartbeat. AnnounceDrain(true) closes Publisher.Done();
		// letting the still-active watcher observe that closure misreports
		// a clean shutdown as lease loss and fires OnLeaseLoss.
		a.watch.stop()
		_ = a.durablePub.Cluster(seal.Token{}).AnnounceDrain(handoffCtx, true)
		cancel()
		if a.peerSrv != nil {
			a.peerSrv.Stop()
		}
		a.router.Close()
		a.servers.Wait()
	} else {
		drainErr = a.manager.Drain(nil)
	}
	if drainErr != nil {
		drainErr = fmt.Errorf("drain failed: %w", drainErr)
	}
	a.watch.stop()
	if a.durablePub != nil {
		a.durablePub.Close()
	}
	if err := ctx.Err(); err != nil && !errors.Is(serverErr, err) {
		serverErr = errors.Join(serverErr, err)
	}
	a.shutdownErr = errors.Join(serverErr, drainErr)
}
