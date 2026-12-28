package store

import (
	"context"
	"math/rand/v2"
	"time"
)

type noThrottleWaitsKey struct{}

// WithoutThrottleWaits returns a context for which ThrottleWait allows no wait.
// Adapters then report a throttled read, list or delete at once, and PutIfSettled
// keeps its short pause. The longer 429 waits of the S3 adapters are not affected.
func WithoutThrottleWaits(ctx context.Context) context.Context {
	return context.WithValue(ctx, noThrottleWaitsKey{}, true)
}

// ThrottleWait returns the pause before retry attempt, counted from 0: 100, 200,
// then 400 ms, plus up to half as jitter. It returns false after the last retry
// or if ctx comes from WithoutThrottleWaits.
func ThrottleWait(ctx context.Context, attempt int) (time.Duration, bool) {
	if attempt >= 3 || ctx.Value(noThrottleWaitsKey{}) != nil {
		return 0, false
	}
	wait := (100 * time.Millisecond) << attempt
	return wait + rand.N(wait/2), true
}
