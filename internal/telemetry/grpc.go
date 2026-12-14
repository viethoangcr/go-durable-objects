package telemetry

import (
	"context"
	"maps"
	"slices"

	"go.opentelemetry.io/otel"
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

func Incoming(ctx context.Context) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)
	return otel.GetTextMapPropagator().Extract(ctx, carrier{md})
}

func Inject(ctx context.Context, md metadata.MD) {
	otel.GetTextMapPropagator().Inject(ctx, carrier{md})
}
