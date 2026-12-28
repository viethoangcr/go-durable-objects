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
