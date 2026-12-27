// Package godo provides a reusable application lifecycle and typed
// configuration for hosting custom durable actor registries on one node or, with
// [Config.Cluster], across replicas.
//
// The low-level [actor] and [durable] packages remain usable directly. Package
// godo coordinates registry validation, storage startup probes, actor manager
// creation, optional alarm workers, managed or caller-supplied HTTP/gRPC/health
// listeners, lease-loss fencing, and graceful drain without bundling any demo
// namespaces, static assets, or example environment dependencies.
//
// # Lifecycle
//
// Typical usage builds a [Config] with [LocalConfig], [LocalConfigFromEnv], or
// [ConfigFromEnv], creates an [App] with [New], registers namespaces with
// [App.Register] or [App.RegisterAll], and runs it with [App.Run] (or [App.Start]
// with [App.Wait] to observe runtime failures and [App.Shutdown] to release
// resources). Signals and process exit remain the caller's responsibility.
//
// # Quick start
//
// See examples/inventory for a complete service that builds from its own Go
// module: https://github.com/viethoangcr/go-durable-objects/tree/main/examples/inventory
//
// # Transports, authorization and observability
//
// Managed listeners are optional: mount [App.HTTPHandler] and [App.RegisterGRPC]
// on servers you own, or call [App.Invoke] in process. [Config.Auth] authorizes
// client operations before admission; without it every caller is accepted.
// [Config.Diagnostics] takes the logger, metrics registry and tracer. See the
// callerOwnedServers example.
//
// # Configuration precedence and safety
//
// Explicit fields on [Config] override defaults. [ConfigFromEnv] loads and
// validates environment variables via internal/config and sets loopback bind
// defaults (127.0.0.1:8080 and 127.0.0.1:9090). [LocalConfigFromEnv] rejects
// every durable-only environment variable. Provisional write-behind replies
// remain strictly opt-in via [Config.WriteBehindWindows].
//
// Caller-owned cache directories ([actor.Options.Dir]) are never cleared unless
// [ServerOptions.CleanOwnedCacheDir] is explicitly set to true. Formatting a
// [Config] redacts all storage credentials.
package godo
