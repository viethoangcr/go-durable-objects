package main

import (
	"context"
	"net/http"
	"net/http/pprof"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/viethoangcr/go-durable-objects/examples/chat"
	"github.com/viethoangcr/go-durable-objects/examples/editor"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

func configureTelemetry(ctx context.Context) (func(), error) {
	return telemetry.Configure(ctx)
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
