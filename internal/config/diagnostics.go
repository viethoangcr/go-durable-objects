package config

// DiagnosticsRuntime holds runtime profiling and observability toggles.
type DiagnosticsRuntime struct {
	PprofEnabled bool
}

// ClusterRuntime holds multi-replica placement and routing toggles.
type ClusterRuntime struct {
	StickyLocalPlacement bool
}

var (
	diagPprof = boolSpec{
		name: "PPROF_ENABLED", def: false,
		meaning: "Expose /debug/pprof/ handlers on the health listener (:7000 single, :7001 multi).",
		tuning:  "Enable only on trusted internal networks during CPU/heap/goroutine profiling.",
	}
	clusterStickyLocal = boolSpec{
		name: "STICKY_LOCAL_PLACEMENT", def: false, durableOnly: true,
		meaning: "Claim cold actors locally on the receiving pod when healthy, aligning placement with consistent-hash L7 proxies.",
		tuning:  "Enable (1) only when fronted by an actor-sticky proxy (Envoy ring_hash/maglev or NGINX consistent hash on x-actor-key); leave 0 under round-robin.",
	}
)

func diagnosticsSettingDocs() []SettingDoc {
	return docsFor("Diagnostics & Cluster",
		diagPprof,
		clusterStickyLocal,
		SettingDoc{
			Name: "POD_IP", Default: `""`, Range: "IPv4/IPv6",
			Meaning: "Enables multi-replica peer routing over mTLS gRPC on :7000 and moves health/metrics to :7001.",
			Tuning:  "Populate via Kubernetes Downward API status.podIP in multi-replica deployments.",
		},
		SettingDoc{
			Name: "COUNTER_SCHEMA", Default: "1", Range: "1 | 2",
			Meaning: "Example counter namespace schema version used for rolling-upgrade testing.",
			Tuning:  "Leave unset/1 outside schema-upgrade drills.",
		},
		SettingDoc{
			Name: "OTEL_SERVICE_NAME", Default: "(unset)", Range: "string",
			Meaning: "Optional OpenTelemetry service name for OTLP/HTTP trace export.",
			Tuning:  "Pair with OTEL_EXPORTER_OTLP_ENDPOINT or OTEL_EXPORTER_OTLP_TRACES_ENDPOINT.",
		},
		SettingDoc{
			Name: "OTEL_EXPORTER_OTLP_ENDPOINT", Default: "(unset)", Range: "HTTP(S) URL",
			Meaning: "Optional OTLP/HTTP collector base URL for trace export.",
			Tuning:  "Use OTEL_TRACES_SAMPLER / OTEL_TRACES_SAMPLER_ARG to bound tracing overhead on high-RPS pods.",
		},
		SettingDoc{
			Name: "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", Default: "(unset)", Range: "HTTP(S) URL",
			Meaning: "Optional OTLP/HTTP traces-specific endpoint override.",
			Tuning:  "Overrides OTEL_EXPORTER_OTLP_ENDPOINT when exporting traces to a dedicated path.",
		},
	)
}

func loadDiagnosticsRuntime(getenv func(string) string) (DiagnosticsRuntime, error) {
	pprofEnabled, err := diagPprof.parse(getenv)
	if err != nil {
		return DiagnosticsRuntime{}, err
	}
	return DiagnosticsRuntime{PprofEnabled: pprofEnabled}, nil
}

func loadClusterRuntime(getenv func(string) string) (ClusterRuntime, error) {
	sticky, err := clusterStickyLocal.parse(getenv)
	if err != nil {
		return ClusterRuntime{}, err
	}
	return ClusterRuntime{StickyLocalPlacement: sticky}, nil
}
