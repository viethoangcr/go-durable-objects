package godo

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func (a *App) serveHTTP(srv *http.Server, ln net.Listener, name string) {
	serve := srv.Serve
	if srv.TLSConfig != nil {
		serve = func(ln net.Listener) error { return srv.ServeTLS(ln, "", "") }
	}
	if err := serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		a.fail(fmt.Errorf("serve %s: %w", name, err))
	}
}

func (a *App) metricsHandler() http.Handler {
	d := a.cfg.Diagnostics
	gatherer := d.MetricsGatherer
	if gatherer == nil {
		if d.MetricsRegisterer == nil {
			return promhttp.Handler()
		}
		gatherer = d.MetricsRegisterer.(prometheus.Gatherer) // checked by Config.Validate
	}
	return promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{})
}

func (a *App) healthMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", a.metricsHandler())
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
	if a.peerSrv == nil {
		a.servers.Wait()
	}
	return errors.Join(grpcErr, httpErr, healthErr)
}

func shutdownHTTP(ctx context.Context, srv *http.Server) error {
	if err := srv.Shutdown(ctx); err != nil {
		return errors.Join(err, srv.Close())
	}
	return nil
}
