package azblob

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	refreshBefore = 5 * time.Minute  // refresh when less than this remains
	refreshPause  = 30 * time.Second // between fetches while the token is valid
	retryPause    = time.Second      // after a failed fetch without a valid token
	fetchTimeout  = 30 * time.Second
)

// TokenSource caches the token of a caller's hook and refreshes it before it
// expires. Clients can share one.
type TokenSource struct {
	fetch func(context.Context) (string, time.Time, error)

	mu      sync.Mutex
	token   string
	expires time.Time
	call    *tokenCall // the running fetch, or nil
	last    time.Time  // when the latest fetch ended
	err     error      // its result
}

type tokenCall struct {
	ctx   context.Context
	done  chan struct{} // closed when token and err are set
	token string
	err   error
}

// NewTokenSource returns nil if fetch is nil.
func NewTokenSource(fetch func(context.Context) (string, time.Time, error)) *TokenSource {
	if fetch == nil {
		return nil
	}
	return &TokenSource{fetch: fetch}
}

// get returns the current token without waiting if it is valid, and may start a
// refresh. Otherwise it waits for the running fetch, which outlives ctx.
func (s *TokenSource) get(ctx context.Context) (string, error) {
	s.mu.Lock()
	left := time.Until(s.expires)
	var due bool
	if left > 0 {
		due = left < refreshBefore && time.Since(s.last) >= refreshPause
	} else {
		due = s.err == nil || time.Since(s.last) >= retryPause
	}
	if due && s.call == nil {
		callCtx, cancel := context.WithTimeout(context.Background(), fetchTimeout)
		s.call = &tokenCall{ctx: callCtx, done: make(chan struct{})}
		go s.run(s.call, cancel)
	}
	token, call, err := s.token, s.call, s.err
	s.mu.Unlock()
	if left > 0 {
		return token, nil
	}
	if call == nil {
		return "", err
	}
	select {
	case <-call.done:
	case <-call.ctx.Done(): // the hook may ignore its context
	case <-ctx.Done():
	}
	select {
	case <-call.done:
		return call.token, call.err
	default:
		return "", fmt.Errorf("azure storage token: %w", cmp.Or(ctx.Err(), call.ctx.Err()))
	}
}

func (s *TokenSource) run(call *tokenCall, cancel context.CancelFunc) {
	var token string
	var expires time.Time
	err := errors.New("azure storage token: the hook did not return") // it called runtime.Goexit
	defer func() {
		s.mu.Lock()
		if err == nil {
			s.token, s.expires = token, expires
		}
		s.call, s.last, s.err = nil, time.Now(), err
		s.mu.Unlock()
		call.token, call.err = token, err
		close(call.done)
		cancel()
	}()
	token, expires, err = s.callHook(call.ctx)
}

// callHook returns either a valid token or an error, which never contains the
// token or the value of a panic.
func (s *TokenSource) callHook(ctx context.Context) (token string, expires time.Time, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("panic of type %T", v)
		}
		if err != nil {
			token, err = "", fmt.Errorf("azure storage token: %w", err)
		}
	}()
	token, expires, err = s.fetch(ctx)
	// Expiry is wall-clock time; a monotonic reading can stop while the host sleeps.
	expires = expires.Round(0)
	switch {
	case err != nil:
	case token == "" || strings.ContainsFunc(token, func(r rune) bool { return r <= ' ' || r > '~' }):
		err = errors.New("the hook returned an empty or malformed token")
	case time.Until(expires) <= 0:
		err = errors.New("the hook returned an expired token or no expiry time")
	}
	return token, expires, err
}
