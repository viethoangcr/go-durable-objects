package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
)

// Kinds of failure, matched with errors.Is. Timeouts match
// context.DeadlineExceeded and caller cancellation matches context.Canceled.
var (
	ErrInvalid         = errors.New("godo: invalid request")
	ErrUnauthenticated = errors.New("godo: unauthenticated")
	ErrForbidden       = errors.New("godo: forbidden")
	ErrNotFound        = errors.New("godo: namespace or method not found")
	ErrConflict        = errors.New("godo: idempotency key belongs to another request")
	ErrTooLarge        = errors.New("godo: request or response too large")
	ErrOverloaded      = errors.New("godo: overloaded")
	ErrHandlerFailed   = errors.New("godo: handler failed")
	ErrStorageFull     = errors.New("godo: actor storage is full")
	ErrUnavailable     = errors.New("godo: unavailable")
	// ErrUnknownOutcome matches every Error whose Unknown field is set.
	ErrUnknownOutcome = errors.New("godo: outcome unknown")

	// ErrGenerationChanged means the actor was deleted and recreated. Reload the
	// state and subscribe again from zero.
	ErrGenerationChanged = errors.New("godo: actor generation changed")
	// ErrGap means the stream skipped a durable event.
	ErrGap = errors.New("godo: gap in durable events")
	// ErrBufferFull means events arrived faster than they were acknowledged.
	ErrBufferFull = errors.New("godo: event buffer full")
)

// Error describes a failed Call or stream.
type Error struct {
	Kind  error // one of the package errors, a context error, or nil when Headers failed
	Cause error // underlying error, if any
	// Status is the last HTTP status, or zero without a response.
	Status   int
	Attempts int
	// Unknown means an attempt may have committed the mutation, even if a later
	// one was refused. Report it as unknown, not failed, and settle it with the
	// same Operation.
	Unknown bool

	retry bool
}

// Error implements error.
func (e *Error) Error() string {
	kind := e.Kind
	if kind == nil {
		kind = errors.New("godo: request not sent")
	}
	s := kind.Error()
	if e.Status != 0 {
		s += fmt.Sprintf(" (HTTP %d)", e.Status)
	}
	if e.Attempts > 0 {
		s += fmt.Sprintf(" after %d attempts", e.Attempts)
	}
	if e.Unknown {
		s += ", outcome unknown"
	}
	if e.Cause != nil {
		s += ": " + e.Cause.Error()
	}
	return s
}

// Unwrap exposes the kind and cause to errors.Is and errors.As.
func (e *Error) Unwrap() []error {
	var errs []error
	if e.Unknown {
		errs = append(errs, ErrUnknownOutcome)
	}
	for _, err := range []error{e.Kind, e.Cause} {
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

func statusError(status int) *Error {
	e := &Error{Status: status}
	switch status {
	case http.StatusBadRequest:
		e.Kind = ErrInvalid
	case http.StatusUnauthorized:
		e.Kind = ErrUnauthenticated
	case http.StatusForbidden:
		e.Kind = ErrForbidden
	case http.StatusNotFound:
		e.Kind = ErrNotFound
	case http.StatusConflict:
		e.Kind = ErrConflict
	case http.StatusRequestEntityTooLarge:
		e.Kind = ErrTooLarge
	case http.StatusTooManyRequests:
		e.Kind, e.retry = ErrOverloaded, true
	case http.StatusInternalServerError:
		e.Kind = ErrHandlerFailed
	case http.StatusInsufficientStorage:
		e.Kind = ErrStorageFull
	case http.StatusBadGateway, http.StatusServiceUnavailable:
		e.Kind, e.Unknown, e.retry = ErrUnavailable, true, true
	case http.StatusRequestTimeout, http.StatusGatewayTimeout:
		e.Kind, e.Unknown, e.retry = context.DeadlineExceeded, true, true
	default: // not a status the runtime sends
		e.Kind, e.Unknown = ErrUnavailable, true
	}
	return e
}
