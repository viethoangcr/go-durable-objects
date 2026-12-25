// Package linearizability is test support that checks client histories of one
// or more counter actors against a sequential counter. Only tests and the
// scripts/kind/checkhistory command may import it.
package linearizability

import (
	"errors"
	"net/http"
	"slices"
	"sync"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Outcome is what one attempt proves about its operation.
type Outcome int

const (
	// Unknown attempts may take effect at any time after the call, or never.
	Unknown Outcome = iota
	// OK attempts returned the durable result.
	OK
	// Rejected attempts never take effect.
	Rejected
)

// ErrorOutcome classifies the result of a Router or Manager call. The router
// reports these errors only if no earlier attempt of the same call was
// ambiguous, the manager only before commit, and the publisher maps storage
// throttling to ErrOverloaded only without store.ErrOutcomeUnknown. Everything
// else, including handler errors and expired contexts, stays Unknown.
func ErrorOutcome(err error) Outcome {
	switch {
	case err == nil:
		return OK
	case errors.Is(err, actor.ErrInvalid), errors.Is(err, actor.ErrNotFound),
		errors.Is(err, actor.ErrConflict), errors.Is(err, actor.ErrOverloaded):
		return Rejected
	default:
		return Unknown
	}
}

// HTTPOutcome classifies a response from actor.Server, which maps the errors
// rejected by ErrorOutcome to 400, 404, 409 and 429 and refuses an oversized
// body with 413 before invoking the actor. Zero means no complete response.
func HTTPOutcome(status int) Outcome {
	switch status {
	case http.StatusOK:
		return OK
	case http.StatusBadRequest, http.StatusNotFound, http.StatusConflict,
		http.StatusRequestEntityTooLarge, http.StatusTooManyRequests:
		return Rejected
	default:
		return Unknown
	}
}

// Attempt is one request as its client saw it. A key makes it an increment;
// attempts sharing an actor and key are one logical mutation. Without a key it
// reads the counter. Value is meaningful for OK, and Return unless Unknown.
type Attempt struct {
	Client, Actor, Key string
	Call, Return       int64
	Outcome            Outcome
	Value              int64
}

// Recorder collects attempts from concurrent clients. Its clock counts events,
// so attempts that share a wall or synctest timestamp keep their real order:
// one precedes another only if it returned before the other was called.
type Recorder struct {
	mu       sync.Mutex
	clock    int64
	attempts []Attempt
}

// Call records an invocation that is about to start. The client calls the
// result once with the response; until then the attempt is Unknown.
func (r *Recorder) Call(client, actor, key string) func(value int64, outcome Outcome) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clock++
	i := len(r.attempts)
	r.attempts = append(r.attempts, Attempt{Client: client, Actor: actor, Key: key, Call: r.clock})
	return func(value int64, outcome Outcome) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.clock++
		a := &r.attempts[i]
		a.Return, a.Value, a.Outcome = r.clock, value, outcome
	}
}

// Attempts returns a copy of the history recorded so far.
func (r *Recorder) Attempts() []Attempt {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.attempts)
}
