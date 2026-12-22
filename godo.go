package godo

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	"google.golang.org/grpc"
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
	api         actor.Server
	httpHandler http.Handler
	httpSrv     *http.Server
	grpcSrv     *grpc.Server
	healthSrv   *http.Server
	httpAddr    string
	grpcAddr    string
	healthAddr  string
	servers     sync.WaitGroup

	telShutdown func()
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

// Register adds a single actor namespace before Start. It rejects empty
// namespaces, definitions without runnable methods, duplicate namespaces, and
// calls after Start.
func (a *App) Register(namespace string, def actor.Definition) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shuttingDown.Load() {
		return ErrClosed
	}
	if a.startDone != nil || a.started {
		return ErrAlreadyStarted
	}
	if err := validateDefinition(namespace, def, a.registry); err != nil {
		return err
	}
	a.registry[namespace] = cloneDefinition(def)
	return nil
}

// RegisterAll atomically validates and registers every namespace in reg before
// Start. If any entry is invalid or duplicated, no namespaces are added.
func (a *App) RegisterAll(reg actor.Registry) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shuttingDown.Load() {
		return ErrClosed
	}
	if a.startDone != nil || a.started {
		return ErrAlreadyStarted
	}
	staged := maps.Clone(a.registry)
	for ns, def := range reg {
		if err := validateDefinition(ns, def, staged); err != nil {
			return err
		}
		staged[ns] = cloneDefinition(def)
	}
	a.registry = staged
	return nil
}

func validateDefinition(namespace string, def actor.Definition, existing actor.Registry) error {
	if namespace == "" {
		return errors.New("actor namespace cannot be empty")
	}
	if _, dup := existing[namespace]; dup {
		return fmt.Errorf("%w: %q", ErrDuplicateNamespace, namespace)
	}
	if def.WriteBehindWindow != 0 {
		return fmt.Errorf("namespace %q: configure write-behind through Config.WriteBehindWindows", namespace)
	}
	if len(def.Methods) == 0 {
		return fmt.Errorf("namespace %q must register at least one method", namespace)
	}
	for name, method := range def.Methods {
		if name == "" || method.Handle == nil {
			return fmt.Errorf("namespace %q method %q must have a non-empty name and Handle", namespace, name)
		}
	}
	return nil
}

func cloneDefinition(def actor.Definition) actor.Definition {
	def.Methods = maps.Clone(def.Methods)
	if def.Migrations != nil {
		m := make([]string, len(def.Migrations))
		copy(m, def.Migrations)
		def.Migrations = m
	}
	return def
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
			for i := len(closers) - 1; i >= 0; i-- {
				closers[i]()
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
	var telShutdown func()
	if a.cfg.Diagnostics.Telemetry {
		shutdown, err := telemetry.Configure(ctx)
		if err != nil {
			return err
		}
		telShutdown = shutdown
		closers = append(closers, shutdown)
	}

	var pub actor.Publisher
	var err error
	if a.pubFactory != nil {
		pub, err = a.pubFactory(ctx)
	} else if a.cfg.Volatile {
		pub = actor.NewVolatile(a.cfg.VolatileBudget)
	} else {
		startup, cancel := context.WithTimeout(ctx, a.cfg.Server.StartupTimeout)
		defer cancel()
		dp, openErr := durable.Open(startup, a.cfg.Storage)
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

	api := actor.Server{Manager: mgr}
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
	a.api = api
	a.httpHandler = handler
	a.telShutdown = telShutdown
	a.started = true

	if grpcLn != nil {
		a.grpcSrv = api.GRPC()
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
			ReadTimeout:  a.cfg.Server.ReadTimeout,
			WriteTimeout: a.cfg.Server.WriteTimeout,
		}
		a.httpAddr = httpLn.Addr().String()
		a.servers.Go(func() { a.serveHTTP(a.httpSrv, httpLn, "HTTP") })
	}

	if healthLn != nil {
		a.healthSrv = &http.Server{
			Handler:           a.healthMux(),
			ReadHeaderTimeout: 2 * time.Second,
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
			dp.RunAlarms(alarmCtx, mgr, reg, nil)
		}()
	}

	if done := doneChannel(pub); done != nil {
		watchCtx, cancel := context.WithCancel(context.Background())
		a.watchDone = make(chan struct{})
		a.watchCancel = cancel
		go func() {
			defer close(a.watchDone)
			select {
			case <-watchCtx.Done():
			case <-done:
				a.fail(durable.ErrFenced)
			}
		}()
	}

	return nil
}

func (a *App) serveHTTP(srv *http.Server, ln net.Listener, name string) {
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		a.fail(fmt.Errorf("serve %s: %w", name, err))
	}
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

func (a *App) healthMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	if a.cfg.Diagnostics.PprofEnabled {
		mux.HandleFunc("GET /debug/pprof/", pprof.Index)
		mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	}
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		if !a.Ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	return mux
}

func doneChannel(pub actor.Publisher) <-chan struct{} {
	if p, ok := pub.(interface{ Done() <-chan struct{} }); ok {
		return p.Done()
	}
	return nil
}

// Run starts the App if not already started, blocks until ctx is canceled or a
// fatal error (such as lease loss or listener failure) occurs, or Shutdown
// begins. It waits for cleanup up to ServerOptions.ShutdownTimeout.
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
// or gRPC.
func (a *App) Invoke(ctx context.Context, req *actor.Request) (*actor.Response, error) {
	a.mu.Lock()
	mgr := a.manager
	started := a.started
	a.mu.Unlock()
	if !started || mgr == nil {
		return nil, ErrNotStarted
	}
	if a.shuttingDown.Load() || a.failure() != nil {
		return nil, actor.ErrUnavailable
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

// HTTPAddr returns the bound HTTP listener address, or empty if disabled.
func (a *App) HTTPAddr() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.httpAddr
}

// GRPCAddr returns the bound gRPC listener address, or empty if disabled.
func (a *App) GRPCAddr() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.grpcAddr
}

// HealthAddr returns the bound health listener address, or empty if disabled.
func (a *App) HealthAddr() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.healthAddr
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
	if a.watchCancel != nil {
		a.watchCancel()
		<-a.watchDone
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
	drainErr := a.manager.DrainErr(nil)
	if drainErr != nil {
		drainErr = fmt.Errorf("drain failed: %w", drainErr)
	}
	if a.durablePub != nil {
		a.durablePub.Close()
	}
	if a.telShutdown != nil {
		a.telShutdown()
	}
	if err := ctx.Err(); err != nil && !errors.Is(serverErr, err) {
		serverErr = errors.Join(serverErr, err)
	}
	a.shutdownErr = errors.Join(serverErr, drainErr)
}

func (a *App) shutdownServers(ctx context.Context) error {
	var wg sync.WaitGroup
	var grpcErr, httpErr, healthErr error
	if a.grpcSrv != nil {
		wg.Go(func() {
			stopped := make(chan struct{})
			go func() {
				a.grpcSrv.GracefulStop()
				close(stopped)
			}()
			select {
			case <-stopped:
			case <-ctx.Done():
				a.grpcSrv.Stop()
				grpcErr = ctx.Err()
			}
		})
	}
	if a.httpSrv != nil {
		wg.Go(func() { httpErr = shutdownHTTP(ctx, a.httpSrv) })
	}
	if a.healthSrv != nil {
		wg.Go(func() { healthErr = shutdownHTTP(ctx, a.healthSrv) })
	}
	wg.Wait()
	a.servers.Wait()
	return errors.Join(grpcErr, httpErr, healthErr)
}

func shutdownHTTP(ctx context.Context, srv *http.Server) error {
	if err := srv.Shutdown(ctx); err != nil {
		return errors.Join(err, srv.Close())
	}
	return nil
}
