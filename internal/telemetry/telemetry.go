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
	// StoreRequests counts object-store client calls by provider, operation, bounded purpose and outcome.
	StoreRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "godo_store_requests_total", Help: "Object-store client calls by provider, operation, purpose and outcome.",
	}, []string{"provider", "operation", "purpose", "outcome"})
	// StoreBytes counts bytes sent to and received from object storage by provider, direction and purpose.
	StoreBytes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "godo_store_bytes_total", Help: "Object-store payload bytes transferred.",
	}, []string{"provider", "direction", "purpose"})
	// StoreDuration tracks object-store call latency by provider, operation and outcome.
	StoreDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "godo_store_request_seconds", Help: "Object-store request latency.",
		Buckets: []float64{.001, .002, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
	}, []string{"provider", "operation", "outcome"})
	// ClockSkew records the passively observed local-minus-store clock skew in seconds.
	ClockSkew = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "godo_clock_skew_seconds", Help: "Passively measured local minus object-store HTTP Date skew.",
	})
	// JournalGroupSize records how many turns were folded into each publication group.
	JournalGroupSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "godo_journal_group_size", Help: "Turns folded per publication group.",
		Buckets: []float64{1, 2, 4, 8, 16, 32, 64, 128},
	})
	// JournalSealEntries records how many descriptors were packed into each sealed .seg object.
	JournalSealEntries = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "godo_journal_seal_entries", Help: "Descriptors packed per sealed segment.",
		Buckets: []float64{1, 2, 4, 8, 16, 32, 64},
	})
	// WriteBehindDirty tracks actors holding unpublished provisional commits.
	WriteBehindDirty = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "godo_write_behind_dirty_actors", Help: "Actors with unpublished write-behind commits.",
	})
	// WriteBehindAge tracks the age in seconds of the oldest unpublished provisional commit.
	WriteBehindAge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "godo_write_behind_oldest_unpublished_seconds", Help: "Age of the oldest unpublished write-behind commit.",
	})
	// PressureScore reports normalized [0,1] per-dimension and composite resource pressure.
	PressureScore = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "godo_pressure_score", Help: "Normalized [0,1] resource pressure score by dimension.",
	}, []string{"dimension"})
	// EvictionBand reports the active adaptive eviction band (0=abundant, 1=elevated, 2=scarce, 3=critical).
	EvictionBand = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "godo_eviction_band", Help: "Active adaptive eviction band (0=abundant, 1=elevated, 2=scarce, 3=critical).",
	})
	// ActorDemotions counts actor tier demotions (hot_to_warm, warm_to_evicted).
	ActorDemotions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "godo_actor_demotions_total", Help: "Actor tier demotions by transition.",
	}, []string{"tier"})
	// ActorReopens counts actor activations and local DB reopens (from_warm, from_cold).
	ActorReopens = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "godo_actor_reopens_total", Help: "Actor reopens and cold activations by source tier.",
	}, []string{"tier"})
	// ResidentActors reports the number of actors currently resident on this pod.
	ResidentActors = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "godo_resident_actors", Help: "Currently resident actors managed by this pod.",
	})
	// LocalTurns counts actor handler turns executed locally on this pod.
	LocalTurns = promauto.NewCounter(prometheus.CounterOpts{
		Name: "godo_local_turns_total", Help: "Total actor handler turns executed locally on this pod.",
	})
	Alarms   = promauto.NewCounterVec(prometheus.CounterOpts{Name: "godo_alarm_events_total", Help: "Alarm recovery, forwarding and retry events."}, []string{"event"})
	AlarmLag = promauto.NewHistogram(prometheus.HistogramOpts{Name: "godo_alarm_lag_seconds", Help: "Time from due timestamp to handler start.", Buckets: []float64{1, 2, 5, 10, 30, 60, 300, 900}})
	Streams  = promauto.NewGauge(prometheus.GaugeOpts{Name: "godo_streams", Help: "Admitted client and proxy streams."})
	Pending  = promauto.NewGauge(prometheus.GaugeOpts{Name: "godo_pending_bytes", Help: "Bytes charged to unpublished actor work."})
)

type purposeKey struct{}

// WithPurpose attaches a bounded static object-store purpose label to ctx.
func WithPurpose(ctx context.Context, purpose string) context.Context {
	if purpose == "" {
		return ctx
	}
	return context.WithValue(ctx, purposeKey{}, purpose)
}

// Purpose returns the bounded static object-store purpose label from ctx.
func Purpose(ctx context.Context) string {
	if v, ok := ctx.Value(purposeKey{}).(string); ok && v != "" {
		return v
	}
	return "other"
}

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
