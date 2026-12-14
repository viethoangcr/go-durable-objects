// Package telemetry instruments fixed operation names only. Actor keys,
// payloads, credentials and raw error text never become dimensions.
package telemetry

import (
	"context"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/trace"
)

var (
	operations = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "godo_operation_seconds", Help: "Operation latency including failed attempts.",
		Buckets: []float64{.001, .005, .01, .025, .05, .1, .5, 1, 5, 15, 30, 60, 300, 900},
	}, []string{"operation", "outcome"})
	Alarms   = promauto.NewCounterVec(prometheus.CounterOpts{Name: "godo_alarm_events_total", Help: "Alarm recovery, forwarding and retry events."}, []string{"event"})
	AlarmLag = promauto.NewHistogram(prometheus.HistogramOpts{Name: "godo_alarm_lag_seconds", Help: "Time from due timestamp to handler start.", Buckets: []float64{1, 2, 5, 10, 30, 60, 300, 900}})
	Streams  = promauto.NewGauge(prometheus.GaugeOpts{Name: "godo_streams", Help: "Admitted client and proxy streams."})
	Pending  = promauto.NewGauge(prometheus.GaugeOpts{Name: "godo_pending_bytes", Help: "Bytes charged to unpublished actor work."})
)

func Configure(ctx context.Context) (func(), error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		return func() {}, nil
	}
	exporter, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	provider := trace.NewTracerProvider(trace.WithBatcher(exporter))
	otel.SetTracerProvider(provider)
	return func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = provider.Shutdown(stop)
	}, nil
}

func Start(ctx context.Context, name string) (context.Context, func(error)) {
	start := time.Now()
	ctx, span := otel.Tracer("godo").Start(ctx, name)
	return ctx, func(err error) {
		outcome := "ok"
		if err != nil {
			outcome = "error"
			span.SetStatus(codes.Error, "")
		}
		span.End()
		operations.WithLabelValues(name, outcome).Observe(time.Since(start).Seconds())
	}
}
