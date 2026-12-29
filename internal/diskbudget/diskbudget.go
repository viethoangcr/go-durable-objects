// Package diskbudget lets a publisher ask the actor manager for disk space once
// it knows the size of the database it restores. It travels in the context, so
// the public actor.Publisher interface does not depend on it.
package diskbudget

import "context"

type key struct{}

// With returns a context whose restores call reserve.
func With(ctx context.Context, reserve func(bytes int64) error) context.Context {
	return context.WithValue(ctx, key{}, reserve)
}

// Reserve asks for room for a database of this many bytes. A restore calls it
// before it writes that much. It succeeds if nobody set a budget.
func Reserve(ctx context.Context, bytes int64) error {
	reserve, ok := ctx.Value(key{}).(func(int64) error)
	if !ok {
		return nil
	}
	return reserve(bytes)
}
