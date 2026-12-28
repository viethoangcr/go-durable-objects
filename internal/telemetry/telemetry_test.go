package telemetry

import (
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
)

func TestTelemetryExportAndPropagation(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	defer otel.SetTracerProvider(otel.GetTracerProvider())
	defer otel.SetTextMapPropagator(otel.GetTextMapPropagator())
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	tel, err := New(Options{}) // nil options use the globals
	if err != nil {
		t.Fatal(err)
	}
	ctx, finish := tel.Start(t.Context(), "invoke")
	md := metadata.MD{}
	tel.Inject(ctx, md)
	remote := tel.Incoming(metadata.NewIncomingContext(t.Context(), md))
	if parent := trace.SpanContextFromContext(remote); !parent.IsRemote() || parent.TraceID() != trace.SpanContextFromContext(ctx).TraceID() {
		t.Error("missing peer trace context")
	}
	finish(errors.New("private-key-value"))
	spans := exporter.GetSpans()
	if len(spans) != 1 || spans[0].Name != "invoke" || strings.Contains(fmt.Sprintf("%+v", spans), "private-key-value") {
		t.Errorf("wrong trace fields: %+v", spans)
	}
	out := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(out, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(out.Body.String(), `godo_operation_seconds_count{operation="invoke",outcome="error"}`) {
		t.Error("missing invoke failure metric")
	}
}
