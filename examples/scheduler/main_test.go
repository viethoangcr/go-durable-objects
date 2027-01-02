package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/viethoangcr/go-durable-objects/examples/scheduler/internal/actors/job"
)

func TestWebhookRedirectIsAFailure(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle("/runs", http.RedirectHandler("/runs/", http.StatusMovedPermanently))
	mux.HandleFunc("/runs/", func(http.ResponseWriter, *http.Request) {})
	server := httptest.NewServer(mux)
	defer server.Close()
	if err := webhook(server.URL+"/runs/")(t.Context(), job.Task{ID: "hello/1"}); err != nil {
		t.Fatal(err)
	}
	if err := webhook(server.URL+"/runs")(t.Context(), job.Task{ID: "hello/1"}); err == nil {
		t.Fatal("a redirected run counts as a success")
	}
}
