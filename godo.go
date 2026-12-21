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
	// ErrDuplicateNamespace is returned when registering a namespace more than once.
	ErrDuplicateNamespace = errors.New("duplicate actor namespace")
)

// App hosts a custom actor.Registry with validated configuration, optional
// managed HTTP/gRPC/health listeners, lease-loss monitoring, and graceful drain.
type App struct {
	cfg      Config
	registry actor.Registry

	mu           sync.Mutex
	starting     bool
	started      bool
	shuttingDown atomic.Bool
	fenced       atomic.Bool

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

	telShutdown func()
	alarmCancel context.CancelFunc
	alarmDone   chan struct{}
	watchCancel context.CancelFunc
	watchDone   chan struct{}

	errCh        chan error
	shutdownOnce sync.Once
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
		cfg:      cfg,
		registry: make(actor.Registry),
		errCh:    make(chan error, 8),
	}, nil
}

// Register adds a single actor namespace before Start. It rejects empty
// namespaces, definitions without runnable methods, duplicate namespaces, and
// calls after Start.
func (a *App) Register(namespace string, def actor.Definition) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.starting || a.started {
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
	if a.starting || a.started {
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
func (a *App) Start(ctx context.Context) (retErr error) {
	a.mu.Lock()
	if a.starting || a.started {
		a.mu.Unlock()
		return ErrAlreadyStarted
	}
	a.starting = true
	a.shuttingDown.Store(false)
	a.fenced.Store(false)
	reg := maps.Clone(a.registry)
	a.mu.Unlock()

	for ns, window := range a.cfg.WriteBehindWindows {
		def, ok := reg[ns]
		if !ok {
			a.resetStarting()
			return fmt.Errorf("unknown namespace %q in write-behind windows", ns)
		}
		def.WriteBehindWindow = window
		reg[ns] = def
	}

	var closers []func()
	defer func() {
		if retErr != nil {
			for i := len(closers) - 1; i >= 0; i-- {
				closers[i]()
			}
			a.resetStarting()
		}
	}()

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

	var alarmCancel context.CancelFunc
	var alarmDone chan struct{}
	if dp != nil && a.cfg.Alarms.Enabled {
		alarmCtx, cancel := context.WithCancel(context.Background())
		alarmDone = make(chan struct{})
		alarmCancel = cancel
		go func() {
			defer close(alarmDone)
			dp.RunAlarms(alarmCtx, mgr, reg, nil)
		}()
		closers = append(closers, func() {
			alarmCancel()
			<-alarmDone
		})
	}

	// Bind and start optional gRPC, HTTP, and health listeners.
	var grpcSrv *grpc.Server
	var grpcAddr string
	if a.cfg.Server.GRPCListener != nil || a.cfg.Server.GRPCAddr != "" {
		ln := a.cfg.Server.GRPCListener
		if ln == nil {
			ln, err = net.Listen("tcp", a.cfg.Server.GRPCAddr)
			if err != nil {
				return fmt.Errorf("listen gRPC: %w", err)
			}
		}
		grpcSrv = api.GRPC()
		grpcAddr = ln.Addr().String()
		closers = append(closers, func() {
			grpcSrv.Stop()
			_ = ln.Close()
		})
		go func() {
			if err := grpcSrv.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				a.sendErr(fmt.Errorf("serve gRPC: %w", err))
			}
		}()
	}

	var httpSrv *http.Server
	var httpAddr string
	if a.cfg.Server.HTTPListener != nil || a.cfg.Server.HTTPAddr != "" {
		ln := a.cfg.Server.HTTPListener
		if ln == nil {
			ln, err = net.Listen("tcp", a.cfg.Server.HTTPAddr)
			if err != nil {
				return fmt.Errorf("listen HTTP: %w", err)
			}
		}
		httpSrv = &http.Server{
			Handler:      handler,
			ReadTimeout:  a.cfg.Server.ReadTimeout,
			WriteTimeout: a.cfg.Server.WriteTimeout,
		}
		httpAddr = ln.Addr().String()
		closers = append(closers, func() {
			_ = httpSrv.Close()
			_ = ln.Close()
		})
		go func() {
			if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				a.sendErr(fmt.Errorf("serve HTTP: %w", err))
			}
		}()
	}

	var healthSrv *http.Server
	var healthAddr string
	if a.cfg.Server.HealthListener != nil || a.cfg.Server.HealthAddr != "" {
		ln := a.cfg.Server.HealthListener
		if ln == nil {
			ln, err = net.Listen("tcp", a.cfg.Server.HealthAddr)
			if err != nil {
				return fmt.Errorf("listen health: %w", err)
			}
		}
		healthSrv = &http.Server{
			Handler:           a.healthMux(),
			ReadHeaderTimeout: 2 * time.Second,
		}
		healthAddr = ln.Addr().String()
		closers = append(closers, func() {
			_ = healthSrv.Close()
			_ = ln.Close()
		})
		go func() {
			if err := healthSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				a.sendErr(fmt.Errorf("serve health: %w", err))
			}
		}()
	}

	var watchCancel context.CancelFunc
	var watchDone chan struct{}
	if done := doneChannel(pub); done != nil {
		watchCtx, cancel := context.WithCancel(context.Background())
		watchDone = make(chan struct{})
		watchCancel = cancel
		go func() {
			defer close(watchDone)
			select {
			case <-watchCtx.Done():
			case <-done:
				a.fenced.Store(true)
				a.sendErr(durable.ErrFenced)
			}
		}()
	}

	a.mu.Lock()
	a.pub = pub
	a.durablePub = dp
	a.manager = mgr
	a.api = api
	a.httpHandler = handler
	a.httpSrv = httpSrv
	a.grpcSrv = grpcSrv
	a.healthSrv = healthSrv
	a.httpAddr = httpAddr
	a.grpcAddr = grpcAddr
	a.healthAddr = healthAddr
	a.telShutdown = telShutdown
	a.alarmCancel = alarmCancel
	a.alarmDone = alarmDone
	a.watchCancel = watchCancel
	a.watchDone = watchDone
	a.started = true
	a.starting = false
	a.mu.Unlock()
	return nil
}

func (a *App) resetStarting() {
	a.mu.Lock()
	a.starting = false
	a.mu.Unlock()
}

func (a *App) sendErr(err error) {
	if err == nil {
		return
	}
	select {
	case a.errCh <- err:
	default:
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
// fatal error (such as lease loss or listener failure) occurs, and then drains
// gracefully via Shutdown.
func (a *App) Run(ctx context.Context) error {
	a.mu.Lock()
	already := a.started
	a.mu.Unlock()
	if !already {
		if err := a.Start(ctx); err != nil {
			return err
		}
	}
	var fatal error
	select {
	case <-ctx.Done():
	case fatal = <-a.errCh:
	}
	drainCtx, cancel := context.WithTimeout(context.Background(), a.cfg.Server.ShutdownTimeout)
	defer cancel()
	shutdownErr := a.Shutdown(drainCtx)
	if fatal != nil {
		return fatal
	}
	return shutdownErr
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
	if a.shuttingDown.Load() || a.fenced.Load() {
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

// Ready reports whether the App is started, not shutting down, not fenced, and
// backed by a ready durable publisher.
func (a *App) Ready() bool {
	a.mu.Lock()
	started := a.started
	dp := a.durablePub
	a.mu.Unlock()
	if !started || a.shuttingDown.Load() || a.fenced.Load() {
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

// Shutdown stops admission, drains streams and pending writes before closing the
// publisher, and releases all managed resources. Repeated calls return the
// original shutdown result.
func (a *App) Shutdown(ctx context.Context) error {
	a.mu.Lock()
	started := a.started
	a.mu.Unlock()
	if !started {
		return nil
	}
	a.shutdownOnce.Do(func() {
		a.shuttingDown.Store(true)
		if a.watchCancel != nil {
			a.watchCancel()
			<-a.watchDone
		}
		if a.manager != nil {
			a.manager.DrainStreams(ctx, a.cfg.Server.StreamDrainWindow)
		}
		if a.grpcSrv != nil {
			stopped := make(chan struct{})
			go func() {
				a.grpcSrv.GracefulStop()
				close(stopped)
			}()
			select {
			case <-stopped:
			case <-ctx.Done():
				a.grpcSrv.Stop()
			}
		}
		if a.httpSrv != nil {
			_ = a.httpSrv.Shutdown(ctx)
		}
		if a.healthSrv != nil {
			_ = a.healthSrv.Shutdown(ctx)
		}
		if a.manager != nil {
			if err := a.manager.DrainErr(nil); err != nil {
				a.shutdownErr = fmt.Errorf("drain failed: %w", err)
			}
		}
		if a.alarmCancel != nil {
			a.alarmCancel()
			<-a.alarmDone
		}
		if a.durablePub != nil {
			a.durablePub.Close()
		}
		if a.telShutdown != nil {
			a.telShutdown()
		}
	})
	return a.shutdownErr
}
