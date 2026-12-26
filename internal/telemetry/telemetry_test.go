package telemetry

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
)

func TestTelemetryExportAndPropagation(t *testing.T) {
	received := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path != "/v1/traces" {
			t.Errorf("path %s", r.URL.Path)
		}
		received <- string(body)
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer server.Close()
	defer otel.SetTracerProvider(otel.GetTracerProvider())
	defer otel.SetTextMapPropagator(otel.GetTextMapPropagator())
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", server.URL+"/v1/traces")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_on")
	shutdown, err := Configure(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	tel, err := New(Options{})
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
	shutdown()
	select {
	case data := <-received:
		if !strings.Contains(data, "invoke") || strings.Contains(data, "private-key-value") {
			t.Error("wrong trace fields")
		}
	default:
		t.Error("no exported trace")
	}
	out := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(out, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(out.Body.String(), `godo_operation_seconds_count{operation="invoke",outcome="error"}`) {
		t.Error("missing invoke failure metric")
	}
}
