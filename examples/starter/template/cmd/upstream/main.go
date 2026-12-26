// Command upstream is the public API. It authenticates callers and maps each
// route to one fixed actor method. It keeps no state, so run any number of
// replicas. It builds without CGO and never needs storage credentials.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"syscall"
	"time"

	"github.com/viethoangcr/go-durable-objects/client"
)

const (
	namespace    = "counter"
	maxBodyBytes = 1024
	maxAmount    = 1_000_000
	callBudget   = 10 * time.Second
)

var (
	partPattern      = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	operationPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
)

func main() {
	addr := flag.String("http", "127.0.0.1:8081", "HTTP listen address")
	flag.Parse()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *addr); err != nil {
		slog.Error("upstream failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, addr string) error {
	backend := os.Getenv("GODO_URL")
	if backend == "" {
		backend = "http://127.0.0.1:8080"
	}
	handler, err := newHandler(backend, os.Getenv("API_TOKENS"))
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:     handler,
		ReadTimeout: 10 * time.Second, WriteTimeout: 2 * callBudget, IdleTimeout: time.Minute,
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	stopped := make(chan error, 1)
	go func() {
		<-ctx.Done()
		drain, cancel := context.WithTimeout(context.Background(), 2*callBudget)
		defer cancel()
		stopped <- server.Shutdown(drain)
	}()
	slog.Info("listening", "url", "http://"+listener.Addr().String())
	if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return <-stopped
}

type upstream struct {
	backend *client.Client
	tenants map[string]string // by bearer token
}

func newHandler(backendURL, tokens string) (http.Handler, error) {
	backend, err := client.New(client.Config{BaseURL: backendURL, Retry: client.RetryOptions{Budget: callBudget}})
	if err != nil {
		return nil, err
	}
	u := &upstream{backend: backend}
	if err := json.Unmarshal([]byte(tokens), &u.tenants); err != nil || len(u.tenants) == 0 {
		return nil, errors.New(`API_TOKENS must be a JSON object such as {"<token>":"<tenant>"}`)
	}
	for token, tenant := range u.tenants {
		if token == "" || !partPattern.MatchString(tenant) {
			return nil, errors.New("API_TOKENS has an empty token or an invalid tenant")
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /counters/{id}", u.get)
	mux.HandleFunc("POST /counters/{id}/add", u.add)
	return mux, nil
}

func (u *upstream) get(w http.ResponseWriter, r *http.Request) {
	actorID, _, ok := u.authorize(w, r)
	if !ok {
		return
	}
	u.call(w, r, client.Operation{Namespace: namespace, ActorID: actorID, Method: "get", ReadOnly: true})
}

func (u *upstream) add(w http.ResponseWriter, r *http.Request) {
	actorID, key, ok := u.authorize(w, r)
	if !ok {
		return
	}
	var in struct {
		Amount int64 `json:"amount"`
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil || json.Unmarshal(body, &in) != nil || in.Amount < 1 || in.Amount > maxAmount {
		fail(w, http.StatusBadRequest, "invalid_amount")
		return
	}
	// A retry must send the same bytes, also after an upgrade: never change this
	// encoding for "add".
	payload, err := json.Marshal(in)
	if err != nil {
		fail(w, http.StatusInternalServerError, "internal")
		return
	}
	u.call(w, r, client.Operation{Namespace: namespace, ActorID: actorID, Method: "add", Key: key, Payload: payload})
}

// authorize returns the actor and, for a mutation, the idempotency key. Sample
// only: verify a session or signed token from your identity provider instead.
func (u *upstream) authorize(w http.ResponseWriter, r *http.Request) (actorID, key string, ok bool) {
	const scheme = "Bearer "
	header := r.Header.Get("Authorization")
	if len(header) <= len(scheme) || header[:len(scheme)] != scheme || u.tenants[header[len(scheme):]] == "" {
		w.Header().Set("WWW-Authenticate", "Bearer")
		fail(w, http.StatusUnauthorized, "unauthenticated")
		return "", "", false
	}
	id := r.PathValue("id")
	if !partPattern.MatchString(id) {
		fail(w, http.StatusBadRequest, "invalid_id")
		return "", "", false
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		key = r.Header.Get("Idempotency-Key")
		if !operationPattern.MatchString(key) {
			fail(w, http.StatusBadRequest, "invalid_idempotency_key")
			return "", "", false
		}
	}
	return u.tenants[header[len(scheme):]] + ":" + id, key, true
}

func (u *upstream) call(w http.ResponseWriter, r *http.Request, op client.Operation) {
	result, err := u.backend.Call(r.Context(), op)
	switch {
	case err == nil:
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(result.Payload)
	case errors.Is(err, client.ErrUnknownOutcome):
		// The change may exist. The caller must repeat the same request and key.
		fail(w, http.StatusGatewayTimeout, "outcome_unknown")
	case errors.Is(err, client.ErrConflict):
		fail(w, http.StatusConflict, "idempotency_conflict")
	case errors.Is(err, client.ErrOverloaded), errors.Is(err, client.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		w.Header().Set("Retry-After", "1")
		fail(w, http.StatusServiceUnavailable, "unavailable")
	default:
		slog.ErrorContext(r.Context(), "backend call failed", "method", op.Method, "error", err)
		fail(w, http.StatusBadGateway, "backend_error")
	}
}

func fail(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code})
}
