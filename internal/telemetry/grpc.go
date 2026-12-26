package telemetry

import (
	"context"
	"maps"
	"net/http"
	"slices"

	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc/metadata"
)

type carrier struct{ metadata.MD }

func (c carrier) Get(key string) string {
	if values := c.MD.Get(key); len(values) == 1 {
		return values[0]
	}
	return ""
}

func (c carrier) Set(key, value string) { c.MD.Set(key, value) }
func (c carrier) Keys() []string        { return slices.Collect(maps.Keys(c.MD)) }

// Incoming extracts trace context from incoming gRPC metadata.
func (t *Telemetry) Incoming(ctx context.Context) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)
	return t.propagator().Extract(ctx, carrier{md})
}

// Extract reads trace context from HTTP request headers.
func (t *Telemetry) Extract(ctx context.Context, h http.Header) context.Context {
	return t.propagator().Extract(ctx, propagation.HeaderCarrier(h))
}

// Inject writes trace context to outgoing gRPC metadata.
func (t *Telemetry) Inject(ctx context.Context, md metadata.MD) {
	t.propagator().Inject(ctx, carrier{md})
}
