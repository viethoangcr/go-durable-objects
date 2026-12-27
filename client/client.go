// Package client calls godo actors over HTTP and follows their durable events
// over WebSocket. It needs neither CGO nor SQLite. Payload codecs, actor ID
// rules and user authorization stay in the calling service.
//
// Go callers that need gRPC use the generated client in proto/actor/v1; the
// package example shows the matching retry and cursor rules.
package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

const defaultMaxResponseBytes = 8 << 20

// Config describes one actor service. Only BaseURL is required.
type Config struct {
	// BaseURL is an http or https URL. A path prefix is kept.
	BaseURL string
	// Headers adds credentials before every attempt and every stream connection,
	// so tokens can rotate. An error ends a Call without sending the attempt.
	Headers func(ctx context.Context, h http.Header) error
	// StickyRouting sends x-actor-key, a routing hint for a proxy that hashes it
	// to keep each actor on one replica.
	StickyRouting bool
	// Propagator injects the caller's trace context. Nil uses the OpenTelemetry
	// global.
	Propagator propagation.TextMapPropagator
	// Transport holds TLS, proxy and connection pool settings for calls and
	// streams. Nil uses a pool sized for one busy service.
	Transport *http.Transport
	// WrapTransport wraps Transport for calls, such as with client spans or
	// metrics. Each attempt passes through it. Streams do not use it.
	WrapTransport func(http.RoundTripper) http.RoundTripper
	// MaxResponseBytes bounds a result. Zero means 8 MiB.
	MaxResponseBytes int64
	// Retry bounds the attempts of one Call and the delay between them.
	Retry RetryOptions
}

// RetryOptions bounds retries. Before retry n, the client waits a random time
// between zero and min(MaxDelay, BaseDelay × 2ⁿ).
type RetryOptions struct {
	// Budget covers all attempts and waits of one Call. Zero means 10 seconds. An
	// earlier deadline on the caller's context wins.
	Budget time.Duration
	// AttemptTimeout bounds one attempt within the budget. Zero means 5 seconds.
	AttemptTimeout time.Duration
	// BaseDelay is the unit of exponential backoff. Zero means 100 ms.
	BaseDelay time.Duration
	// MaxDelay caps one wait. Zero means 2 seconds.
	MaxDelay time.Duration
	// MaxAttempts caps the attempts of one Call. Zero leaves only the budget.
	MaxAttempts int
}

func (r RetryOptions) backoff(retry int) time.Duration {
	limit := min(float64(r.MaxDelay), float64(r.BaseDelay)*math.Exp2(float64(retry)))
	return time.Duration(rand.Float64() * limit)
}

// Client is safe for concurrent use. Reuse one per service to reuse connections.
type Client struct {
	cfg    Config
	base   string
	http   *http.Client
	dialer *websocket.Dialer
}

// New validates cfg and returns a client. It makes no connection.
func New(cfg Config) (*Client, error) {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil {
		return nil, invalid("BaseURL is not a valid URL")
	}
	if u.Scheme != "http" && u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, invalid("BaseURL must be an http(s) URL without credentials, query or fragment")
	}
	r := &cfg.Retry
	if r.Budget < 0 || r.AttemptTimeout < 0 || r.BaseDelay < 0 || r.MaxDelay < 0 || r.MaxAttempts < 0 || cfg.MaxResponseBytes < 0 {
		return nil, invalid("limits must not be negative")
	}
	setDefault(&r.Budget, 10*time.Second)
	setDefault(&r.AttemptTimeout, 5*time.Second)
	setDefault(&r.BaseDelay, 100*time.Millisecond)
	setDefault(&r.MaxDelay, 2*time.Second)
	setDefault(&cfg.MaxResponseBytes, defaultMaxResponseBytes)
	if cfg.Transport == nil {
		cfg.Transport = &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          256,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: time.Second,
		}
	}
	tlsConfig := &tls.Config{}
	if cfg.Transport.TLSClientConfig != nil {
		tlsConfig = cfg.Transport.TLSClientConfig.Clone()
	}
	tlsConfig.NextProtos = []string{"http/1.1"} // WebSocket upgrades need HTTP/1.1
	var transport http.RoundTripper = cfg.Transport
	if cfg.WrapTransport != nil {
		transport = cfg.WrapTransport(transport)
	}
	return &Client{
		cfg:  cfg,
		base: strings.TrimRight(u.String(), "/"),
		http: &http.Client{
			Transport: transport,
			// Following a redirect could turn the POST into a GET or send
			// credentials to another host.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		dialer: &websocket.Dialer{
			Proxy:             cfg.Transport.Proxy,
			NetDialContext:    cfg.Transport.DialContext,
			NetDialTLSContext: cfg.Transport.DialTLSContext,
			TLSClientConfig:   tlsConfig,
			HandshakeTimeout:  10 * time.Second,
		},
	}, nil
}

func setDefault[T comparable](v *T, def T) {
	var zero T
	if *v == zero {
		*v = def
	}
}

// Operation is one logical request. Encode the payload once and keep the whole
// value, including Key, until the outcome is known: a retry with other bytes is
// a different request. To survive a restart, store it before the first Call.
type Operation struct {
	Namespace string
	ActorID   string // raw; Call escapes it as one path segment
	Method    string
	// Key is the idempotency key. A mutation requires one, and the client never
	// generates it. Use printable ASCII without surrounding spaces.
	Key     string
	Payload []byte
	// ReadOnly marks a method without side effects, which needs no key.
	ReadOnly bool
}

// Result is a committed response.
type Result struct {
	Payload []byte
	// Provisional means the change is not durable yet and a crash can still lose
	// it. Never confirm a business outcome from a provisional result.
	Provisional bool
	Attempts    int
}

// Call runs op, retrying with the same key and bytes until it settles or the
// budget ends. Every failure is an *Error; when its Unknown field is set, the
// mutation may have committed, so keep op and Call it again later.
func (c *Client) Call(ctx context.Context, op Operation) (Result, error) {
	target, err := c.url(op.Namespace, op.ActorID, op.Method)
	if err != nil {
		return Result{}, err
	}
	if op.Key == "" && !op.ReadOnly {
		return Result{}, invalid("a mutation requires an idempotency key")
	}
	if !validKey(op.Key) {
		return Result{}, invalid("the idempotency key must be printable ASCII without surrounding spaces")
	}
	op.Payload = bytes.Clone(op.Payload)
	retry := c.cfg.Retry
	ctx, cancel := context.WithTimeout(ctx, retry.Budget)
	defer cancel()
	deadline, _ := ctx.Deadline()

	unknown := false
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return Result{}, &Error{Kind: err, Attempts: attempt - 1, Unknown: unknown}
		}
		res, failure := c.attempt(ctx, target, op)
		if failure == nil {
			res.Attempts = attempt
			return res, nil
		}
		unknown = unknown || failure.Unknown && !op.ReadOnly
		failure.Attempts, failure.Unknown = attempt, unknown
		wait := retry.backoff(attempt)
		if !failure.retry || attempt == retry.MaxAttempts || time.Until(deadline) <= wait {
			return Result{}, failure
		}
		if err := sleep(ctx, wait); err != nil {
			return Result{}, &Error{Kind: err, Cause: failure, Attempts: attempt, Unknown: unknown}
		}
	}
}

func (c *Client) attempt(parent context.Context, target string, op Operation) (Result, *Error) {
	ctx, cancel := context.WithTimeout(parent, c.cfg.Retry.AttemptTimeout)
	defer cancel()
	header := make(http.Header)
	if err := c.addHeaders(ctx, header, op.Namespace, op.ActorID); err != nil {
		return Result{}, &Error{Kind: ctx.Err(), Cause: err}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(op.Payload))
	if err != nil {
		return Result{}, &Error{Kind: ErrInvalid, Cause: err}
	}
	// Without GetBody, net/http cannot replay the request on its own after a
	// lost reply, which would hide an unknown outcome.
	req.Body, req.GetBody = io.NopCloser(bytes.NewReader(op.Payload)), nil
	req.Header = header
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Del("Idempotency-Key")
	if op.Key != "" {
		req.Header.Set("Idempotency-Key", op.Key)
	}
	// The server gets slightly less time so its answer can arrive before the
	// local deadline.
	deadline, _ := ctx.Deadline()
	ms := (time.Until(deadline) * 9 / 10).Milliseconds()
	req.Header.Set("X-Request-Timeout-Ms", strconv.FormatInt(min(max(ms, 1), math.MaxUint32), 10))

	res, err := c.http.Do(req)
	if err != nil {
		return Result{}, lost(parent, ctx, err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		io.CopyN(io.Discard, res.Body, 4<<10) // let the connection be reused
		return Result{}, statusError(res.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, c.cfg.MaxResponseBytes+1))
	if err != nil {
		return Result{}, lost(parent, ctx, err)
	}
	if int64(len(body)) > c.cfg.MaxResponseBytes {
		return Result{}, &Error{Kind: ErrTooLarge, Status: res.StatusCode, Unknown: true}
	}
	return Result{Payload: body, Provisional: res.Header.Get("X-Actor-Provisional") == "true"}, nil
}

// lost classifies an attempt that ended without a response.
func lost(parent, attempt context.Context, cause error) *Error {
	e := &Error{Kind: ErrUnavailable, Cause: cause, Unknown: true, retry: parent.Err() == nil}
	if err := attempt.Err(); err != nil {
		e.Kind = err
	}
	return e
}

func (c *Client) addHeaders(ctx context.Context, h http.Header, namespace, actorID string) error {
	if c.cfg.Headers != nil {
		if err := c.cfg.Headers(ctx, h); err != nil {
			return fmt.Errorf("add headers: %w", err)
		}
	}
	if c.cfg.StickyRouting {
		h.Set("x-actor-key", escape(namespace)+"/"+escape(actorID))
	}
	p := c.cfg.Propagator
	if p == nil {
		p = otel.GetTextMapPropagator()
	}
	p.Inject(ctx, propagation.HeaderCarrier(h))
	return nil
}

func (c *Client) url(segments ...string) (string, error) {
	var b strings.Builder
	b.WriteString(c.base)
	b.WriteString("/v1/actors")
	for _, s := range segments {
		// Proxies and URL libraries collapse dot segments, escaped or not.
		if s == "" || s == "." || s == ".." || !utf8.ValidString(s) {
			return "", invalid(fmt.Sprintf("%q cannot be a namespace, actor ID or method", s))
		}
		b.WriteByte('/')
		b.WriteString(escape(s))
	}
	return b.String(), nil
}

// escape encodes all but RFC 3986 unreserved characters. The TypeScript client
// must encode the same way, because proxies hash the result for sticky routing.
func escape(segment string) string {
	return pathReserved.Replace(url.PathEscape(segment))
}

// pathReserved covers what url.PathEscape leaves as is.
var pathReserved = strings.NewReplacer(":", "%3A", "@", "%40", "&", "%26", "=", "%3D", "+", "%2B", "$", "%24")

// validKey rejects keys that HTTP would change or refuse.
func validKey(key string) bool {
	for i := range len(key) {
		if key[i] < ' ' || key[i] > '~' {
			return false
		}
	}
	return strings.TrimSpace(key) == key
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func invalid(reason string) *Error {
	return &Error{Kind: ErrInvalid, Cause: errors.New(reason)}
}
