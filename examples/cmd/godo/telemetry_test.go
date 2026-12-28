package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
)

func TestConfigureTelemetryExportsTraces(t *testing.T) {
	received := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		received <- r.URL.Path + string(body)
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer server.Close()
	defer otel.SetTracerProvider(otel.GetTracerProvider())
	defer otel.SetTextMapPropagator(otel.GetTextMapPropagator())
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", server.URL+"/v1/traces")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_on")
	shutdown, err := configureTelemetry(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, span := otel.Tracer("test").Start(t.Context(), "invoke")
	span.End()
	shutdown() // flushes the batch
	select {
	case got := <-received:
		if !strings.HasPrefix(got, "/v1/traces") || !strings.Contains(got, "invoke") {
			t.Errorf("unexpected export %q", got)
		}
	default:
		t.Error("no exported trace")
	}
}
