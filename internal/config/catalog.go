package config

import (
	"fmt"
	"strings"
)

// SettingDoc describes one operator environment variable, its default, valid
// range, operational meaning, and tuning guidance.
type SettingDoc struct {
	Name        string
	Subsystem   string
	Default     string
	Range       string
	DurableOnly bool
	Meaning     string
	Tuning      string
}

// Catalog returns the canonical list of godo operator environment variables
// grouped by subsystem. It backs `godo -help-config` and is verified by tests
// against DurableOnlyEnvVars.
func Catalog() []SettingDoc {
	return []SettingDoc{
		// Storage Provider & Credentials
		{
			Name:        "BUCKET_URL",
			Subsystem:   "Storage Provider",
			Default:     "(required)",
			Range:       "r2://, s3://, az://",
			DurableOnly: true,
			Meaning:     "Exclusive cluster bucket and optional prefix (godo appends v1/ automatically).",
			Tuning:      "Never share one prefix across independent clusters. Use a short prefix to leave room for actor keys.",
		},
		{
			Name:      "R2_ENDPOINT",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "HTTPS URL",
			Meaning:   "Cloudflare R2 S3-compatible endpoint URL (r2:// buckets).",
			Tuning:    "Required when BUCKET_URL uses the r2:// scheme.",
		},
		{
			Name:      "R2_ACCESS_KEY_ID",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "string",
			Meaning:   "Cloudflare R2 access key ID.",
			Tuning:    "Scope to the single bucket used by this cluster.",
		},
		{
			Name:      "R2_SECRET_ACCESS_KEY",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "string",
			Meaning:   "Cloudflare R2 secret access key.",
			Tuning:    "Inject via Secret; never log or bake into images.",
		},
		{
			Name:      "AWS_REGION",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "region name",
			Meaning:   "AWS region for S3 requests (s3:// buckets).",
			Tuning:    "Match the compute cluster region to minimize PUT/GET RTT and egress.",
		},
		{
			Name:      "AWS_ENDPOINT_URL_S3",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "HTTP(S) URL",
			Meaning:   "Optional custom S3 endpoint override (falls back to AWS_ENDPOINT_URL).",
			Tuning:    "Set for S3-compatible stores or local emulators such as gos3mock/MinIO.",
		},
		{
			Name:      "AWS_ACCESS_KEY_ID",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "string",
			Meaning:   "AWS S3 access key ID.",
			Tuning:    "Prefer short-lived credentials or IRSA where supported.",
		},
		{
			Name:      "AWS_SECRET_ACCESS_KEY",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "string",
			Meaning:   "AWS S3 secret access key.",
			Tuning:    "Inject via Secret; never log or bake into images.",
		},
		{
			Name:      "AWS_SESSION_TOKEN",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "string",
			Meaning:   "Optional AWS STS session token for temporary credentials.",
			Tuning:    "Set alongside temporary AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY.",
		},
		{
			Name:      "AWS_VIRTUAL_HOSTED_STYLE_REQUEST",
			Subsystem: "Storage Provider",
			Default:   "0",
			Range:     "0 | 1 | true",
			Meaning:   "Use virtual-hosted-style S3 URLs instead of path-style.",
			Tuning:    "Leave off for emulators and IP endpoints; enable if your S3 gateway requires it.",
		},
		{
			Name:      "AZURE_STORAGE_ACCOUNT",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "account name",
			Meaning:   "Azure Blob Storage account name (az:// containers).",
			Tuning:    "Required when BUCKET_URL uses the az:// scheme.",
		},
		{
			Name:      "AZURE_STORAGE_SERVICE_ENDPOINT",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "HTTP(S) URL",
			Meaning:   "Optional Azure Blob endpoint override.",
			Tuning:    "Set for Azurite or private endpoints; omit for public Azure Blob.",
		},
		{
			Name:      "AZURE_STORAGE_KEY",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "string",
			Meaning:   "Azure Blob shared key credential.",
			Tuning:    "Use AZURE_STORAGE_TOKEN instead when authenticating with bearer tokens.",
		},
		{
			Name:      "AZURE_STORAGE_TOKEN",
			Subsystem: "Storage Provider",
			Default:   "(unset)",
			Range:     "string",
			Meaning:   "Optional Azure Blob bearer token credential.",
			Tuning:    "Alternative to AZURE_STORAGE_KEY for federated/token auth.",
		},

		// Core Operator Settings
		{
			Name:      "LEASE_TTL_S",
			Subsystem: "Core",
			Default:   "20",
			Range:     "15..60",
			Meaning:   "Node lease duration in seconds. Must match across every pod in a cluster.",
			Tuning:    "Lower (15s) speeds failover; raise (30-60s) if object-store latency spikes cause false fencing.",
		},
		{
			Name:      "GROUP_COMMIT_WINDOW_MS",
			Subsystem: "Core",
			Default:   "10",
			Range:     "0..20",
			Meaning:   "Coalescing window to batch concurrent writes into one manifest CAS PUT.",
			Tuning:    "Use 0 for lowest single-writer latency; 10 for mixed SaaS; 15-20 for write-heavy durable or higher-RTT stores. Must be < MAX_PENDING_AGE_S.",
		},
		{
			Name:      "IDLE_DB_CLOSE_DELAY_S",
			Subsystem: "Core",
			Default:   "15",
			Range:     "5..300",
			Meaning:   "Idle delay before closing an open SQLite handle in static eviction mode.",
			Tuning:    "Applies only to EVICTION_POLICY=static. Must be < IDLE_EVICT_DELAY_S when set explicitly.",
		},
		{
			Name:      "MAX_OPEN_DBS_PER_POD",
			Subsystem: "Core",
			Default:   "1000",
			Range:     "500..10000",
			Meaning:   "Maximum simultaneously open SQLite DB handles per pod (~5.4 FDs per writer).",
			Tuning:    "Keep comfortably below (ulimit -n) / 6 to preserve sockets for HTTP, gRPC, and object-store traffic.",
		},
		{
			Name:      "COMPACTION_RATIO",
			Subsystem: "Core",
			Default:   "1",
			Range:     "1..4",
			Meaning:   "Trigger background snapshot compaction when tail bytes reach ratio x snapshot size.",
			Tuning:    "Keep 1 for shortest cold-restore GET chains; raise to 2-4 to trade slower cold restores for fewer compaction PUTs.",
		},

		// Actor Runtime
		{
			Name:        "OPEN_FRESH",
			Subsystem:   "Actor",
			Default:     "1",
			Range:       "0 | 1",
			DurableOnly: true,
			Meaning:     "Defer creating _do_requests until an actor's first mutation so cold reads skip a baseline PUT.",
			Tuning:      "Leave at 1 in production; disable only to match legacy v1 initialization behavior.",
		},
		{
			Name:        "LEASE_BOUNDED_READS",
			Subsystem:   "Actor",
			Default:     "1",
			Range:       "0 | 1",
			DurableOnly: true,
			Meaning:     "Serve clean read-only groups locally while the monotonic lease is valid (0 GETs, bypasses GroupWindow).",
			Tuning:      "Leave at 1 for sub-ms warm reads; set 0 only for strict audit workloads requiring live manifest GETs on every read.",
		},
		{
			Name:      "MAX_ACTORS_PER_POD",
			Subsystem: "Actor",
			Default:   "4096",
			Range:     "256..100000",
			Meaning:   "Maximum resident actors per pod (actor.Options library zero value remains 256).",
			Tuning:    "Raise to 8192-16384 when many idle/pinned actors (e.g. active chatrooms) stay resident; budget RAM for hub + metadata.",
		},
		{
			Name:      "MAX_REQUESTS_PER_ACTOR",
			Subsystem: "Actor",
			Default:   "512",
			Range:     "16..4096",
			Meaning:   "Per-actor mailbox queue depth (actor.Options library zero value remains 128).",
			Tuning:    "Use 128-256 to fail fast (HTTP 429) on hot-actor spikes; 512+ to absorb Zipf bursts at higher tail latency.",
		},
		{
			Name:      "MAX_STREAMS_PER_POD",
			Subsystem: "Actor",
			Default:   "1024",
			Range:     "16..100000",
			Meaning:   "Maximum concurrent WebSocket/gRPC streams per pod across both owner and proxy legs (library zero value stays 256).",
			Tuning:    "Budget ~32 KiB steady (+ up to 256 KiB queued frames) and 1 FD per stream. On 2 GiB pods keep <=8192; with gateway muxing and sticky routing 16384-32768 fits 4 GiB+ pods. Ensure container nofile covers streams + 6 x MAX_OPEN_DBS_PER_POD.",
		},
		{
			Name:      "DISK_HIGH_MIB",
			Subsystem: "Actor",
			Default:   "0 (auto: 7168 MiB)",
			Range:     "2080..1048576",
			Meaning:   "High-water mark for reserved/on-disk actor cache bytes per pod in MiB (0 uses actor.Options default 7 GiB).",
			Tuning:    "Size below your emptyDir limit with headroom. Each open writer reserves 2 x ACTOR_GROWTH_RESERVE_MIB when CachesImage is true (e.g. 1000 open x 2 x 32 MiB = 64 GiB if worst-case, or 2 MiB step = 4 GiB).",
		},
		{
			Name:      "DISK_LOW_MIB",
			Subsystem: "Actor",
			Default:   "0 (auto: 5/7 of high)",
			Range:     "1..1048575",
			Meaning:   "Low-water mark that disk-pressure eviction targets in MiB (0 computes 5/7 of DISK_HIGH_MIB).",
			Tuning:    "Must be strictly less than effective DISK_HIGH_MIB (7168 when unset). Keep 15-30% hysteresis gap below DISK_HIGH_MIB to avoid eviction thrash.",
		},
		{
			Name:      "IDLE_EVICT_DELAY_S",
			Subsystem: "Actor",
			Default:   "0 (auto: 2x idle close)",
			Range:     "10..86400",
			Meaning:   "Static-mode idle delay before releasing an actor's lease and deleting local files (0 = 2 x IDLE_DB_CLOSE_DELAY_S).",
			Tuning:    "Applies primarily to EVICTION_POLICY=static. Must be > IDLE_DB_CLOSE_DELAY_S. Raise to reduce cold restores on bursty polling workloads.",
		},
		{
			Name:      "MAX_TOTAL_PENDING_MIB",
			Subsystem: "Actor",
			Default:   "128",
			Range:     "8..4096",
			Meaning:   "Pod-wide byte budget for queued pending request/response payloads before shedding with HTTP 429.",
			Tuning:    "Size to roughly 5-15% of pod RAM limit so burst queues cannot OOM the container alongside SQLite page cache and stream buffers.",
		},
		{
			Name:      "MAX_WAIT_MS",
			Subsystem: "Actor",
			Default:   "5000",
			Range:     "100..60000",
			Meaning:   "Maximum time a caller waits for admission/turn slot before failing with overload.",
			Tuning:    "Lower (500-2000ms) for interactive APIs behind retryable gateways; keep 5000ms+ for tolerant batch callers.",
		},
		{
			Name:      "MAX_PENDING_AGE_S",
			Subsystem: "Actor",
			Default:   "30",
			Range:     "1..300",
			Meaning:   "Maximum age of queued mutations in an actor's commit pipeline before rejecting overload.",
			Tuning:    "Must be > GROUP_COMMIT_WINDOW_MS. Keep aligned with client/HTTP WriteTimeout (35s default) so stale writes shed before timeout.",
		},
		{
			Name:      "ACTIVATION_TIMEOUT_S",
			Subsystem: "Actor",
			Default:   "21600",
			Range:     "5..21600",
			Meaning:   "Maximum duration an actor activation may run before forced recycling (library zero value stays 900s).",
			Tuning:    "Keep high (21600s / 6h) for long-lived streams/rooms; lower if you want periodic forced rotation for diagnostics.",
		},
		{
			Name:        "MAX_DIRTY_ACTORS_PER_POD",
			Subsystem:   "Actor",
			Default:     "0 (unlimited)",
			Range:       ">= 1",
			DurableOnly: true,
			Meaning:     "Cap on simultaneously dirty write-behind actors per pod.",
			Tuning:      "Set (e.g. 1024-2048) whenever WRITE_BEHIND_WINDOWS is enabled so dirty actors do not pin every DB handle.",
		},
		{
			Name:      "ACTOR_GROWTH_RESERVE_MIB",
			Subsystem: "Actor",
			Default:   "32",
			Range:     "2..32",
			Meaning:   "Per-actor SQLite growth headroom reserved on open and after checkpoint.",
			Tuning:    "Small actors (chat/counters) can use 2-4 MiB to fit more open DBs under DISK_HIGH_MIB; larger single-turn writes need 16-32 MiB to avoid extra checkpoints.",
		},
		{
			Name:      "ACTOR_RESTORE_RESERVE_MIB",
			Subsystem: "Actor",
			Default:   "0 (auto)",
			Range:     "4..1024",
			Meaning:   "Stage-1 disk reservation per cold restore (0 uses 1 GiB in static, 16 MiB in non-static).",
			Tuning:    "Leave 0 for adaptive policies; set explicitly if your actors are consistently much larger than 16 MiB during restore.",
		},
		{
			Name:        "WRITE_BEHIND_WINDOWS",
			Subsystem:   "Actor",
			Default:     `"" (off)`,
			Range:       `JSON map, e.g. {"counter":"2s"}`,
			DurableOnly: true,
			Meaning:     "Per-namespace opt-in provisional write-behind flush target window.",
			Tuning:      "Leave empty for zero-loss synchronous CAS commits. Enable only when provisional replies (lost on abrupt SIGKILL) are acceptable.",
		},

		// Eviction Policy & Pressure
		{
			Name:        "EVICTION_POLICY",
			Subsystem:   "Eviction",
			Default:     "adaptive",
			Range:       "static|adaptive|sieve|s3fifo|wtinylfu|hyperbolic|gdsf|cost_s3fifo|cost_wtinylfu",
			DurableOnly: true,
			Meaning:     "Selects two-tier idle-actor eviction policy and dimension-routed pressure controller.",
			Tuning:      "Use adaptive for general workloads, cost_s3fifo for abrupt cohort shifts, or gdsf for extreme DB size skew. Avoid static in production.",
		},
		{
			Name:        "EVICTION_MEM_LOW_PCT",
			Subsystem:   "Eviction",
			Default:     "55",
			Range:       "1..98",
			DurableOnly: true,
			Meaning:     "Lower bound of container memory pressure normalization band (must be < EVICTION_MEM_HIGH_PCT).",
			Tuning:      "Lower to 45 on noisy-neighbor hosts or bursty pods to shed Tier-2 actors earlier before the 92% admission wall.",
		},
		{
			Name:        "EVICTION_MEM_HIGH_PCT",
			Subsystem:   "Eviction",
			Default:     "85",
			Range:       "2..99",
			DurableOnly: true,
			Meaning:     "Upper bound of container memory pressure normalization band (must be > EVICTION_MEM_LOW_PCT).",
			Tuning:      "Keep below 90 so eviction reaches full pressure before cgroup OOM kills.",
		},
		{
			Name:        "EVICTION_FD_LOW_PCT",
			Subsystem:   "Eviction",
			Default:     "50",
			Range:       "1..98",
			DurableOnly: true,
			Meaning:     "Lower bound of open FD / MaxOpenDBs pressure band (must be < EVICTION_FD_HIGH_PCT).",
			Tuning:      "Lower to 40 on tight ulimit pods so Tier-1 handle closing begins earlier at 0 PUTs.",
		},
		{
			Name:        "EVICTION_FD_HIGH_PCT",
			Subsystem:   "Eviction",
			Default:     "85",
			Range:       "2..99",
			DurableOnly: true,
			Meaning:     "Upper bound of open FD / MaxOpenDBs pressure band (must be > EVICTION_FD_LOW_PCT).",
			Tuning:      "Keep 75-85 to leave FD headroom for incoming streams and peer connections.",
		},
		{
			Name:        "EVICTION_DISK_LOW_PCT",
			Subsystem:   "Eviction",
			Default:     "60",
			Range:       "1..98",
			DurableOnly: true,
			Meaning:     "Lower bound of disk pressure normalization band (must be < EVICTION_DISK_HIGH_PCT).",
			Tuning:      "Pair with DISK_HIGH_MIB/DISK_LOW_MIB to smooth Tier-2 eviction ramps.",
		},
		{
			Name:        "EVICTION_DISK_HIGH_PCT",
			Subsystem:   "Eviction",
			Default:     "85",
			Range:       "2..99",
			DurableOnly: true,
			Meaning:     "Upper bound of disk pressure normalization band (must be > EVICTION_DISK_LOW_PCT).",
			Tuning:      "Keep below 90 so local snapshots and WALs do not fill emptyDir.",
		},
		{
			Name:        "EVICTION_SAMPLE_K",
			Subsystem:   "Eviction",
			Default:     "8",
			Range:       "1..128",
			DurableOnly: true,
			Meaning:     "Candidate sample size for sampled eviction policies (gdsf, hyperbolic, cost_*).",
			Tuning:      "8 is balanced; raise to 16 for slightly better victim quality under extreme size skew at minimal CPU cost.",
		},
		{
			Name:        "EVICTION_MAX_CONCURRENT_RESTORES",
			Subsystem:   "Eviction",
			Default:     "0 (auto)",
			Range:       "1..1024",
			DurableOnly: true,
			Meaning:     "Caps concurrent Stage-1 cold restores (0 = max(16, MaxOpenDBs/4) non-static; godo caps durable.Config at 256).",
			Tuning:      "Set 16-32 explicitly when large DBs restore simultaneously to prevent disk/RSS spikes.",
		},

		// Storage Format & Compaction
		{
			Name:        "PITR_ENABLED",
			Subsystem:   "Storage Format & Compaction",
			Default:     "0",
			Range:       "0 | 1",
			DurableOnly: true,
			Meaning:     "Enable 7-day point-in-time recovery timestamps, .ack receipts, and 512-delta compaction barrier.",
			Tuning:      "Roll out PITR-capable readers first; once enabled and written, do not downgrade to pre-PITR binaries.",
		},
		{
			Name:        "JOURNAL_ENABLED",
			Subsystem:   "Storage Format & Compaction",
			Default:     "1",
			Range:       "0 | 1",
			DurableOnly: true,
			Meaning:     "Enable v2 binary-framed leader.json manifest and sealed .seg segments.",
			Tuning:      "Keep 1 for new clusters; set 0 during upgrade from pre-v2 binaries until all readers support v2.",
		},
		{
			Name:        "JOURNAL_INLINE",
			Subsystem:   "Storage Format & Compaction",
			Default:     "equals JOURNAL_ENABLED (1)",
			Range:       "0 | 1",
			DurableOnly: true,
			Meaning:     "Inline small (<= 12 KiB compressed) LTX deltas directly inside the v2 manifest trailer (1 PUT per commit).",
			Tuning:      "Keep 1 with JOURNAL_ENABLED=1 to cut PUT amplification up to 3x on small mutations.",
		},
		{
			Name:        "JOURNAL_IDLE_CONFIRM_MS",
			Subsystem:   "Storage Format & Compaction",
			Default:     "0 (auto: 2000 ms in v2)",
			Range:       "100..60000",
			DurableOnly: true,
			Meaning:     "Delay in milliseconds before confirming an idle v2 journal segment boundary.",
			Tuning:      "Lower (500-1000ms) for faster seal/idle turnover; raise (5000ms+) for bursty actors to coalesce more deltas.",
		},
		{
			Name:        "COMPACTION_MIN_KIB",
			Subsystem:   "Storage Format & Compaction",
			Default:     "0 (auto: 1024 v2 / 128 v1)",
			Range:       "16..1048576",
			DurableOnly: true,
			Meaning:     "Minimum tail bytes in KiB before background compaction triggers (0 uses publisher default).",
			Tuning:      "Raise to reduce background compaction PUTs on tiny frequently-mutated actors; lower to tighten cold-restore size.",
		},
		{
			Name:        "COMPACTION_MIN_OBJECTS",
			Subsystem:   "Storage Format & Compaction",
			Default:     "0 (auto: 32 v2 / off v1)",
			Range:       "1..10000",
			DurableOnly: true,
			Meaning:     "Minimum delta/segment object count before compaction triggers regardless of byte size.",
			Tuning:      "Lower (16) to shorten cold-restore GET chains on chatty tiny actors; raise (64-128) to lower compaction PUT cost.",
		},
		{
			Name:        "COMPACTION_SHARE_CAS",
			Subsystem:   "Storage Format & Compaction",
			Default:     "0 (auto-on in v2 journal)",
			Range:       "0 | 1",
			DurableOnly: true,
			Meaning:     "Share manifest CAS between compaction and foreground writes (always enabled when JOURNAL_ENABLED=1).",
			Tuning:      "Set 1 only on legacy v1 deployments (JOURNAL_ENABLED=0) to cut conflicting compaction CAS PUTs.",
		},
		{
			Name:        "MAX_CONCURRENT_UPLOADS",
			Subsystem:   "Storage Format & Compaction",
			Default:     "64",
			Range:       "1..512",
			DurableOnly: true,
			Meaning:     "Bounds concurrent object-store publications per pod.",
			Tuning:      "64-128 suits real AWS S3/R2/Azure Blob; lower to 32-48 against single-node emulators so lease heartbeats are never starved.",
		},

		// Alarms
		{
			Name:        "ALARMS_ENABLED",
			Subsystem:   "Alarms",
			Default:     "0",
			Range:       "0 | 1",
			DurableOnly: true,
			Meaning:     "Enable actor alarm handlers and background shard scanners.",
			Tuning:      "Leave 0 if no actor namespace schedules alarms to avoid background LIST traffic.",
		},
		{
			Name:        "ALARM_SHARDS",
			Subsystem:   "Alarms",
			Default:     "16",
			Range:       "1..16",
			DurableOnly: true,
			Meaning:     "Number of active meta/alarms/{00..0f}/ shards scanned by the cluster.",
			Tuning:      "Use 1 across the fleet for low alarm volume to minimize S3 LIST bills; keep 16 for high alarm fan-out.",
		},
		{
			Name:        "ALARM_REPAIR_INTERVAL_S",
			Subsystem:   "Alarms",
			Default:     "3600",
			Range:       ">= 1",
			DurableOnly: true,
			Meaning:     "Interval in seconds between shard-0 RepairAlarms scans.",
			Tuning:      "Keep 3600s in production; lower only during controlled recovery/testing.",
		},

		// Diagnostics & Cluster
		{
			Name:      "PPROF_ENABLED",
			Subsystem: "Diagnostics & Cluster",
			Default:   "0",
			Range:     "0 | 1",
			Meaning:   "Expose /debug/pprof/ handlers on the health listener (:7000 single, :7001 multi).",
			Tuning:    "Enable only on trusted internal networks during CPU/heap/goroutine profiling.",
		},
		{
			Name:      "POD_IP",
			Subsystem: "Diagnostics & Cluster",
			Default:   `""`,
			Range:     "IPv4/IPv6",
			Meaning:   "Enables multi-replica peer routing over mTLS gRPC on :7000 and moves health/metrics to :7001.",
			Tuning:    "Populate via Kubernetes Downward API status.podIP in multi-replica deployments.",
		},
		{
			Name:      "COUNTER_SCHEMA",
			Subsystem: "Diagnostics & Cluster",
			Default:   "1",
			Range:     "1 | 2",
			Meaning:   "Example counter namespace schema version used for rolling-upgrade testing.",
			Tuning:    "Leave unset/1 outside schema-upgrade drills.",
		},
		{
			Name:      "OTEL_SERVICE_NAME",
			Subsystem: "Diagnostics & Cluster",
			Default:   "(unset)",
			Range:     "string",
			Meaning:   "Optional OpenTelemetry service name for OTLP/HTTP trace export.",
			Tuning:    "Pair with OTEL_EXPORTER_OTLP_ENDPOINT or OTEL_EXPORTER_OTLP_TRACES_ENDPOINT.",
		},
		{
			Name:      "OTEL_EXPORTER_OTLP_ENDPOINT",
			Subsystem: "Diagnostics & Cluster",
			Default:   "(unset)",
			Range:     "HTTP(S) URL",
			Meaning:   "Optional OTLP/HTTP collector base URL for trace export.",
			Tuning:    "Use OTEL_TRACES_SAMPLER / OTEL_TRACES_SAMPLER_ARG to bound tracing overhead on high-RPS pods.",
		},
		{
			Name:      "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
			Subsystem: "Diagnostics & Cluster",
			Default:   "(unset)",
			Range:     "HTTP(S) URL",
			Meaning:   "Optional OTLP/HTTP traces-specific endpoint override.",
			Tuning:    "Overrides OTEL_EXPORTER_OTLP_ENDPOINT when exporting traces to a dedicated path.",
		},
	}
}

// FormatCatalog formats Catalog() grouped by subsystem for CLI help output.
func FormatCatalog() string {
	var b strings.Builder
	b.WriteString("godo configuration environment variables\n")
	b.WriteString("Booleans require strict 0 or 1; out-of-range values fail fast at startup.\n")
	b.WriteString("Settings marked [durable-only] are rejected when running with -local.\n")
	lastSub := ""
	for _, s := range Catalog() {
		if s.Subsystem != lastSub {
			lastSub = s.Subsystem
			fmt.Fprintf(&b, "\n=== %s ===\n", lastSub)
		}
		tag := ""
		if s.DurableOnly {
			tag = " [durable-only]"
		}
		fmt.Fprintf(&b, "\n%s%s\n  default: %s | range: %s\n  meaning: %s\n  tuning:  %s\n",
			s.Name, tag, s.Default, s.Range, s.Meaning, s.Tuning)
	}
	return b.String()
}
