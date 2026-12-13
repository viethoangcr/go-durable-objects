package store

import (
	"context"
	"fmt"
	"slices"
)

// Probe checks raw backend semantics before a node can become ready (§3.1).
// Use a fresh boot ID. A failed probe never attempts an unconditional cleanup.
func Probe(ctx context.Context, s Store, node ID) error {
	key := "meta/nodes/" + node.String() + ".probe"
	v1, created, err := s.PutIfAbsent(ctx, key, []byte("1"))
	if err != nil {
		return fmt.Errorf("probe create: %w", err)
	}
	if !created || v1 == "" {
		return fmt.Errorf("probe create: expected a new version")
	}
	items, err := s.List(ctx, key)
	if err != nil {
		return fmt.Errorf("probe list: %w", err)
	}
	if !slices.ContainsFunc(items, func(item ObjectMeta) bool { return item.Key == key }) {
		return fmt.Errorf("probe key missing from list")
	}
	if _, applied, err := s.PutIfAbsent(ctx, key, []byte("2")); err != nil {
		return fmt.Errorf("probe duplicate create: %w", err)
	} else if applied {
		return fmt.Errorf("probe duplicate create succeeded")
	}
	v2, updated, err := s.PutIfMatch(ctx, key, []byte("3"), v1)
	if err != nil {
		return fmt.Errorf("probe update: %w", err)
	}
	if !updated || v2 == "" || v1 == v2 {
		return fmt.Errorf("probe update: expected a changed version")
	}
	if _, applied, err := s.PutIfMatch(ctx, key, []byte("4"), v1); err != nil {
		return fmt.Errorf("probe stale update: %w", err)
	} else if applied {
		return fmt.Errorf("probe stale update succeeded")
	}
	if deleted, err := s.DeleteIfMatch(ctx, key, v1); err != nil {
		return fmt.Errorf("probe stale delete: %w", err)
	} else if deleted {
		return fmt.Errorf("probe stale delete succeeded")
	}
	if deleted, err := s.DeleteIfMatch(ctx, key, v2); err != nil {
		return fmt.Errorf("probe delete: %w", err)
	} else if !deleted {
		return fmt.Errorf("probe delete rejected current version")
	}
	return nil
}
