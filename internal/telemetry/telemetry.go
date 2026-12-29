// Package telemetry instruments fixed operation names only. Actor keys,
// payloads, credentials and raw error text never become dimensions.
package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	oteltrace "go.opentelemetry.io/otel/trace"
)

// Options selects one runtime's observability sinks. Nil fields use the
// process-wide defaults.
type Options struct {
	Logger            *slog.Logger
	MetricsRegisterer prometheus.Registerer
	TracerProvider    oteltrace.TracerProvider
	Propagator        propagation.TextMapPropagator
}

// Telemetry holds one runtime's collectors, logger and tracing. Start, Log,
// Incoming, Extract and Inject also work on a nil receiver.
type Telemetry struct {
	opts Options

	operations *prometheus.HistogramVec
	// StoreRequests counts object-store client calls by provider, operation, bounded purpose and outcome.
	StoreRequests *prometheus.CounterVec
	// StoreBytes counts bytes sent to and received from object storage by provider, direction and purpose.
	StoreBytes *prometheus.CounterVec
	// StoreDuration tracks object-store call latency by provider, operation and outcome.
	StoreDuration *prometheus.HistogramVec
	// ClockSkew records the passively observed local-minus-store clock skew in seconds.
	ClockSkew prometheus.Gauge
	// JournalGroupSize records how many turns were folded into each publication group.
	JournalGroupSize prometheus.Histogram
	// JournalSealEntries records how many descriptors were packed into each sealed .seg object.
	JournalSealEntries prometheus.Histogram
	// WriteBehindDirty tracks actors holding unpublished provisional commits.
	WriteBehindDirty prometheus.Gauge
	// WriteBehindAge tracks the age in seconds of the oldest unpublished provisional commit.
	WriteBehindAge prometheus.Gauge
	// PressureScore reports normalized [0,1] per-dimension and composite resource pressure.
	PressureScore *prometheus.GaugeVec
	// EvictionBand reports the active adaptive eviction band (0=abundant, 1=elevated, 2=scarce, 3=critical).
	EvictionBand prometheus.Gauge
	// ActorDemotions counts actor tier demotions (hot_to_warm, warm_to_evicted).
	ActorDemotions *prometheus.CounterVec
	// ActorReopens counts actor activations and local DB reopens (from_warm, from_cold).
	ActorReopens *prometheus.CounterVec
	// ResidentActors reports the number of actors currently resident on this pod.
	ResidentActors prometheus.Gauge
	// LargeDatabases reports resident actors whose database is at least 10 MiB.
	LargeDatabases prometheus.Gauge
	// LargestDatabase reports the size in bytes of the largest resident database.
	LargestDatabase prometheus.Gauge
	// LocalTurns counts actor handler turns executed locally on this pod.
	LocalTurns prometheus.Counter
	// Alarms counts alarm recovery, forwarding and retry events.
	Alarms *prometheus.CounterVec
	// AlarmLag tracks the time from the due timestamp to handler start.
	AlarmLag prometheus.Histogram
	// Streams tracks admitted client and proxy streams.
	Streams prometheus.Gauge
	// Pending tracks bytes charged to unpublished actor work.
	Pending prometheus.Gauge
	// Rejections counts operations refused before a turn by bounded reason.
	Rejections *prometheus.CounterVec
	// Replays counts mutations answered from a stored idempotent result.
	Replays prometheus.Counter
	// MigrationFailures counts turns rolled back by a failing schema migration.
	MigrationFailures prometheus.Counter
}

// Detached returns shared, unregistered telemetry for code without a
// configured runtime.
var Detached = sync.OnceValue(newTelemetry)

// New registers the runtime's collectors. Collectors already registered by
// another runtime on the same registerer are shared, never duplicated.
func New(opts Options) (*Telemetry, error) {
	t := newTelemetry()
	t.opts = opts
	reg := opts.MetricsRegisterer
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	return t, errors.Join(
		register(reg, &t.operations),
		register(reg, &t.StoreRequests),
		register(reg, &t.StoreBytes),
		register(reg, &t.StoreDuration),
		register(reg, &t.ClockSkew),
		register(reg, &t.JournalGroupSize),
		register(reg, &t.JournalSealEntries),
		register(reg, &t.WriteBehindDirty),
		register(reg, &t.WriteBehindAge),
		register(reg, &t.PressureScore),
		register(reg, &t.EvictionBand),
		register(reg, &t.ActorDemotions),
		register(reg, &t.ActorReopens),
		register(reg, &t.ResidentActors),
		register(reg, &t.LargeDatabases),
		register(reg, &t.LargestDatabase),
		register(reg, &t.LocalTurns),
		register(reg, &t.Alarms),
		register(reg, &t.AlarmLag),
		register(reg, &t.Streams),
		register(reg, &t.Pending),
		register(reg, &t.Rejections),
		register(reg, &t.Replays),
		register(reg, &t.MigrationFailures),
	)
}

func register[C prometheus.Collector](reg prometheus.Registerer, c *C) error {
	err := reg.Register(*c)
	if existing, ok := errors.AsType[prometheus.AlreadyRegisteredError](err); ok {
		shared, ok := existing.ExistingCollector.(C)
		if !ok {
			return err
		}
		*c = shared
		return nil
	}
	return err
}

func newTelemetry() *Telemetry {
	return &Telemetry{
		operations: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "godo_operation_seconds", Help: "Operation latency including failed attempts.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .5, 1, 5, 15, 30, 60, 300, 900},
		}, []string{"operation", "outcome"}),
		StoreRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "godo_store_requests_total", Help: "Object-store client calls by provider, operation, purpose and outcome.",
		}, []string{"provider", "operation", "purpose", "outcome"}),
		StoreBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "godo_store_bytes_total", Help: "Object-store payload bytes transferred.",
		}, []string{"provider", "direction", "purpose"}),
		StoreDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "godo_store_request_seconds", Help: "Object-store request latency.",
			Buckets: []float64{.001, .002, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
		}, []string{"provider", "operation", "outcome"}),
		ClockSkew: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "godo_clock_skew_seconds", Help: "Passively measured local minus object-store HTTP Date skew.",
		}),
		JournalGroupSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "godo_journal_group_size", Help: "Turns folded per publication group.",
			Buckets: []float64{1, 2, 4, 8, 16, 32, 64, 128},
		}),
		JournalSealEntries: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "godo_journal_seal_entries", Help: "Descriptors packed per sealed segment.",
			Buckets: []float64{1, 2, 4, 8, 16, 32, 64},
		}),
		WriteBehindDirty: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "godo_write_behind_dirty_actors", Help: "Actors with unpublished write-behind commits.",
		}),
		WriteBehindAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "godo_write_behind_oldest_unpublished_seconds", Help: "Age of the oldest unpublished write-behind commit.",
		}),
		PressureScore: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "godo_pressure_score", Help: "Normalized [0,1] resource pressure score by dimension.",
		}, []string{"dimension"}),
		EvictionBand: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "godo_eviction_band", Help: "Active adaptive eviction band (0=abundant, 1=elevated, 2=scarce, 3=critical).",
		}),
		ActorDemotions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "godo_actor_demotions_total", Help: "Actor tier demotions by transition.",
		}, []string{"tier"}),
		ActorReopens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "godo_actor_reopens_total", Help: "Actor reopens and cold activations by source tier.",
		}, []string{"tier"}),
		ResidentActors: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "godo_resident_actors", Help: "Currently resident actors managed by this pod.",
		}),
		LargeDatabases: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "godo_large_databases", Help: "Resident actors whose database is at least 10 MiB.",
		}),
		LargestDatabase: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "godo_largest_database_bytes", Help: "Size of the largest resident actor database.",
		}),
		LocalTurns: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "godo_local_turns_total", Help: "Total actor handler turns executed locally on this pod.",
		}),
		Alarms:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "godo_alarm_events_total", Help: "Alarm recovery, forwarding and retry events."}, []string{"event"}),
		AlarmLag: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "godo_alarm_lag_seconds", Help: "Time from due timestamp to handler start.", Buckets: []float64{1, 2, 5, 10, 30, 60, 300, 900}}),
		Streams:  prometheus.NewGauge(prometheus.GaugeOpts{Name: "godo_streams", Help: "Admitted client and proxy streams."}),
		Pending:  prometheus.NewGauge(prometheus.GaugeOpts{Name: "godo_pending_bytes", Help: "Bytes charged to unpublished actor work."}),
		Rejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "godo_rejections_total", Help: "Operations refused before a turn by reason.",
		}, []string{"reason"}),
		Replays: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "godo_idempotent_replays_total", Help: "Mutations answered from a stored idempotent result.",
		}),
		MigrationFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "godo_migration_failures_total", Help: "Turns rolled back by a failing schema migration.",
		}),
	}
}

// Log returns the configured logger, or the current slog default.
func (t *Telemetry) Log() *slog.Logger {
	if t == nil || t.opts.Logger == nil {
		return slog.Default()
	}
	return t.opts.Logger
}

func (t *Telemetry) tracer() oteltrace.Tracer {
	if t == nil || t.opts.TracerProvider == nil {
		return otel.Tracer("godo")
	}
	return t.opts.TracerProvider.Tracer("godo")
}

func (t *Telemetry) propagator() propagation.TextMapPropagator {
	if t == nil || t.opts.Propagator == nil {
		return otel.GetTextMapPropagator()
	}
	return t.opts.Propagator
}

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

// Start begins one bounded operation; call the returned function with its result.
func (t *Telemetry) Start(ctx context.Context, name string) (context.Context, func(error)) {
	start := time.Now()
	metrics := t
	if metrics == nil {
		metrics = Detached()
	}
	ctx, span := t.tracer().Start(ctx, name)
	return ctx, func(err error) {
		outcome := "ok"
		if err != nil {
			outcome = "error"
			span.SetStatus(codes.Error, "")
		}
		span.End()
		metrics.operations.WithLabelValues(name, outcome).Observe(time.Since(start).Seconds())
	}
}
