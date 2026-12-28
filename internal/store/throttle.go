package store

import (
	"context"
	"math/rand/v2"
	"time"
)

type throttleLimitKey struct{}

// WithThrottleLimit returns a context whose operations start no throttling wait
// that would end after t. Unlike a deadline, it cancels no request in flight.
func WithThrottleLimit(ctx context.Context, t time.Time) context.Context {
	return context.WithValue(ctx, throttleLimitKey{}, t)
}

// ThrottleWait returns the pause before retry attempt, counted from 0: 100, 200,
// then 400 ms, plus up to half as jitter. It returns false after the last retry
// or past the limit of ctx.
func ThrottleWait(ctx context.Context, attempt int) (time.Duration, bool) {
	if attempt >= 3 {
		return 0, false
	}
	wait := (100 * time.Millisecond) << attempt
	wait += rand.N(wait / 2)
	if limit, ok := ctx.Value(throttleLimitKey{}).(time.Time); ok && time.Now().Add(wait).After(limit) {
		return 0, false
	}
	return wait, true
}
