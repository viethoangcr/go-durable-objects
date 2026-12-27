package typed

import (
	"bytes"
	"context"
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

	"github.com/viethoangcr/go-durable-objects/actor"
)

const (
	defaultMaxRetries  = 5
	defaultBaseBackoff = 100 * time.Millisecond
	defaultMaxBackoff  = 2 * time.Second
	minTimeoutGrace    = 50 * time.Millisecond
)

// ClientOptions configures HTTPClient transport and retry behavior.
type ClientOptions struct {
	// HTTPClient overrides http.DefaultClient when non-nil.
	HTTPClient *http.Client
	// MaxRetries bounds retry attempts after transient failures (429, 502, 503,
	// 504, and network errors). Zero uses the default (5); negative disables
	// retries.
	MaxRetries int
	// BaseBackoff is the initial exponential backoff delay. Zero defaults to
	// 100ms.
	BaseBackoff time.Duration
	// MaxBackoff caps exponential backoff. Zero defaults to 2s.
	MaxBackoff time.Duration
	// RequestTimeout bounds each attempt when positive. The caller's context
	// deadline, if any, bounds all attempts. X-Request-Timeout-Ms carries the
	// shorter of the two; the client waits slightly longer than RequestTimeout so
	// the server's own timeout response can arrive.
	RequestTimeout time.Duration
}

// HTTPClient invokes actors over godo's HTTP API with idempotent retries on
// transient failures. It implements Invoker.
type HTTPClient struct {
	baseURL        string
	httpClient     *http.Client
	maxRetries     int
	baseBackoff    time.Duration
	maxBackoff     time.Duration
	requestTimeout time.Duration
}

// NewHTTPClient creates an HTTPClient targeting baseURL (for example
// "http://127.0.0.1:8080"). It accepts at most one ClientOptions.
func NewHTTPClient(baseURL string, opts ...ClientOptions) (*HTTPClient, error) {
	if len(opts) > 1 {
		return nil, fmt.Errorf("NewHTTPClient accepts at most one ClientOptions, got %d", len(opts))
	}
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid godo base URL %q", baseURL)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("godo base URL %q must not include query or fragment", baseURL)
	}
	var cfg ClientOptions
	if len(opts) > 0 {
		cfg = opts[0]
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = http.DefaultClient
	}
	retries := cfg.MaxRetries
	if retries == 0 {
		retries = defaultMaxRetries
	} else if retries < 0 {
		retries = 0
	}
	base := cfg.BaseBackoff
	if base <= 0 {
		base = defaultBaseBackoff
	}
	maxB := cfg.MaxBackoff
	if maxB <= 0 {
		maxB = defaultMaxBackoff
	}
	if maxB < base {
		maxB = base
	}
	return &HTTPClient{
		baseURL:        strings.TrimRight(u.String(), "/"),
		httpClient:     hc,
		maxRetries:     retries,
		baseBackoff:    base,
		maxBackoff:     maxB,
		requestTimeout: cfg.RequestTimeout,
	}, nil
}

// Invoke sends req to POST /v1/actors/{namespace}/{actor_id}/{method}, retrying
// transient failures with the identical Idempotency-Key and payload bytes.
//
// Once an attempt has an unknown outcome (a network error, 502, 503 or 504), a
// later rejection cannot settle it, so the final error matches
// actor.ErrUnavailable. An idempotency key with leading or trailing spaces, or
// with control characters, returns actor.ErrInvalid before sending.
func (c *HTTPClient) Invoke(ctx context.Context, req *actor.Request) (*actor.Response, error) {
	if req == nil || req.GetNamespace() == "" || req.GetActorId() == "" || req.GetMethod() == "" {
		return nil, actor.ErrInvalid
	}
	key := req.GetIdempotencyKey()
	if !validHeaderKey(key) {
		return nil, fmt.Errorf("idempotency key has leading or trailing spaces or control characters: %w", actor.ErrInvalid)
	}
	endpoint := fmt.Sprintf("%s/v1/actors/%s/%s/%s",
		c.baseURL,
		url.PathEscape(req.GetNamespace()),
		url.PathEscape(req.GetActorId()),
		url.PathEscape(req.GetMethod()),
	)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(req.GetPayload()))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/octet-stream")
	if key != "" {
		httpReq.Header.Set("Idempotency-Key", key)
	}

	unknown := false
	for attempt := 0; ; attempt++ {
		resp, body, err := c.send(httpReq)
		switch {
		case err != nil:
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if attempt >= c.maxRetries {
				return nil, fmt.Errorf("%w: %w", actor.ErrUnavailable, err)
			}
			unknown = true
		case resp.StatusCode == http.StatusOK:
			out := &actor.Response{Payload: body}
			if resp.Header.Get("X-Actor-Provisional") == "true" {
				out.Metadata = map[string]string{"provisional": "true"}
			}
			return out, nil
		case !isRetryableStatus(resp.StatusCode) || attempt >= c.maxRetries:
			err := classifyHTTPStatus(resp.StatusCode, strings.TrimSpace(string(body)))
			if unknown {
				err = unknownOutcome(err)
			}
			return nil, err
		case resp.StatusCode != http.StatusTooManyRequests:
			unknown = true
		}
		if err := sleepBackoff(ctx, c.backoff(attempt)); err != nil {
			return nil, err
		}
	}
}

// send makes one attempt, bounded by RequestTimeout and the caller's deadline,
// and reads the whole response body.
func (c *HTTPClient) send(req *http.Request) (*http.Response, []byte, error) {
	ctx := req.Context()
	deadline, bounded := ctx.Deadline()
	budget := time.Until(deadline)
	if c.requestTimeout > 0 {
		if !bounded || c.requestTimeout < budget {
			budget = c.requestTimeout
		}
		bounded = true
		grace := max(c.requestTimeout/10, minTimeoutGrace)
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.requestTimeout+grace)
		defer cancel()
	}
	req = req.Clone(ctx)
	body, err := req.GetBody()
	if err != nil {
		return nil, nil, err
	}
	req.Body = body
	if bounded {
		// The server parses the header as a positive 32-bit integer.
		ms := min(max(budget.Milliseconds(), 1), math.MaxUint32)
		req.Header.Set("X-Request-Timeout-Ms", strconv.FormatInt(ms, 10))
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return resp, data, err
}

// validHeaderKey reports whether key reaches the server unchanged as a header
// value. An empty key is valid because queries send none.
func validHeaderKey(key string) bool {
	for i := range len(key) {
		if key[i] < ' ' || key[i] == 0x7f {
			return false
		}
	}
	return strings.Trim(key, " ") == key
}

// unknownOutcome reports err as actor.ErrUnavailable. Only a deadline, which
// also leaves the outcome unknown, stays matchable; a rejection does not.
func unknownOutcome(err error) error {
	switch {
	case errors.Is(err, actor.ErrUnavailable):
		return err
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%w: %w", actor.ErrUnavailable, err)
	default:
		return fmt.Errorf("%w: last attempt: %v", actor.ErrUnavailable, err)
	}
}

func (c *HTTPClient) backoff(attempt int) time.Duration {
	delay := c.baseBackoff
	for range attempt {
		delay *= 2
		if delay >= c.maxBackoff {
			delay = c.maxBackoff
			break
		}
	}
	// Jitter in [0.5*delay, 1.0*delay] to spread retry storms.
	half := delay / 2
	if half <= 0 {
		return delay
	}
	return half + time.Duration(rand.Int64N(int64(half)+1))
}

func sleepBackoff(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func isRetryableStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func classifyHTTPStatus(code int, msg string) error {
	switch code {
	case http.StatusBadRequest:
		return wrapMessage(actor.ErrInvalid, msg)
	case http.StatusNotFound:
		return wrapMessage(actor.ErrNotFound, msg)
	case http.StatusConflict:
		return wrapMessage(actor.ErrConflict, msg)
	case http.StatusTooManyRequests:
		return wrapMessage(actor.ErrOverloaded, msg)
	case http.StatusServiceUnavailable, http.StatusBadGateway:
		return wrapMessage(actor.ErrUnavailable, msg)
	case http.StatusGatewayTimeout:
		return wrapMessage(context.DeadlineExceeded, msg)
	case http.StatusRequestTimeout:
		return wrapMessage(context.Canceled, msg)
	default:
		if msg == "" {
			return fmt.Errorf("actor HTTP status %d", code)
		}
		return fmt.Errorf("actor HTTP status %d: %s", code, msg)
	}
}

func wrapMessage(sentinel error, msg string) error {
	if msg == "" || msg == sentinel.Error() {
		return sentinel
	}
	return fmt.Errorf("%w: %s", sentinel, msg)
}
