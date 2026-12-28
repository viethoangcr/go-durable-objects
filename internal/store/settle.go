package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"
)

// PutIfSettled creates if version is empty, otherwise replaces that version.
// The body must identify a unique operation (e.g. a manifest nonce or lease
// sequence). After an ambiguous PUT, a different current body cannot prove
// our operation never committed: callers must check durable history (§15.2).
func PutIfSettled(ctx context.Context, s Store, key string, body []byte, version string) (string, bool, error) {
	if version != "" && !validVersion(version) {
		return "", false, errors.New("invalid conditional write version")
	}
	const maxRetries = 3
	for attempt := 0; ; attempt++ {
		var next string
		var applied bool
		var err error
		if version == "" {
			next, applied, err = s.PutIfAbsent(ctx, key, body)
		} else {
			next, applied, err = s.PutIfMatch(ctx, key, body, version)
		}
		if err == nil && (applied || attempt == 0) {
			if applied && (!validVersion(next) || next == version) {
				return "", false, fmt.Errorf("%w: missing or unchanged write version", ErrOutcomeUnknown)
			}
			return next, applied, nil
		}
		if err != nil && !errors.Is(err, ErrOutcomeUnknown) {
			if attempt == 0 {
				return "", false, err
			}
			return "", false, errors.Join(ErrOutcomeUnknown, err)
		}

		// Read back at once even if the store throttles: a wait could use up the
		// rest of ctx and leave an applied write unseen.
		throttled := errors.Is(err, ErrThrottled)
		// A retry can lose its precondition to the first, delayed PUT.
		current, observed, err := s.Get(ctx, key)
		if err == nil && bytes.Equal(body, current) {
			if !validVersion(observed) || observed == version {
				return "", false, fmt.Errorf("%w: missing or unchanged readback version", ErrOutcomeUnknown)
			}
			return observed, true, nil
		}
		missing := errors.Is(err, ErrNotFound)
		if err != nil && !missing {
			return "", false, errors.Join(ErrOutcomeUnknown, err)
		}
		unchanged := (version == "" && missing) || (version != "" && !missing && observed == version)
		if !unchanged {
			// The original PUT may have committed, but its guard is now
			// unusable. Lease keepers must stop even while history is unknown.
			return "", false, errors.Join(ErrOutcomeUnknown, ErrGuardLost)
		}
		if attempt == maxRetries {
			return "", false, ErrOutcomeUnknown
		}
		delay := (10 * time.Millisecond) << attempt
		if p, ok := s.(ContentionPauser); ok {
			if custom := p.ContentionPause(); custom > 0 {
				delay = custom
			}
		}
		if throttled {
			if wait, ok := ThrottleWait(ctx, attempt); ok {
				delay = max(delay, wait)
			}
		}
		select {
		case <-ctx.Done():
			return "", false, errors.Join(ErrOutcomeUnknown, ctx.Err())
		case <-time.After(delay):
		}
	}
}
