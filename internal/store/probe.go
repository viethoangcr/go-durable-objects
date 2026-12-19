package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
)

// Probe checks raw backend semantics before a node can become ready (§3.1).
// Every attempt has a disposable key outside the membership namespace.
func Probe(ctx context.Context, s Store, node ID) error {
	key := "meta/probes/" + node.String() + "/" + NewID().String()
	initial := probeBody(false)
	v1, created, err := s.PutIfAbsent(ctx, key, initial)
	if err != nil {
		return fmt.Errorf("probe create: %w", err)
	}
	if !created || !validVersion(v1) {
		return errors.New("probe create: expected a new version")
	}
	items, err := s.List(ctx, key)
	if err != nil {
		return fmt.Errorf("probe list: %w", err)
	}
	if !slices.ContainsFunc(items, func(item ObjectMeta) bool { return item.Key == key }) {
		return errors.New("probe key missing from list")
	}
	if _, applied, err := s.PutIfAbsent(ctx, key, probeBody(false)); err != nil {
		return fmt.Errorf("probe duplicate create: %w", err)
	} else if applied {
		return errors.New("probe duplicate create succeeded")
	}
	if err := probeRead(ctx, s, key, initial, v1); err != nil {
		return err
	}

	current := v1
	for _, deleted := range []bool{false, true} {
		body := probeBody(deleted)
		next, updated, err := s.PutIfMatch(ctx, key, body, current)
		if err != nil {
			return fmt.Errorf("probe update (deleted=%t): %w", deleted, err)
		}
		if !updated || !validVersion(next) || next == current || next == v1 {
			return fmt.Errorf("probe update (deleted=%t): expected a fresh version", deleted)
		}
		if _, applied, err := s.PutIfMatch(ctx, key, probeBody(false), current); err != nil {
			return fmt.Errorf("probe stale update: %w", err)
		} else if applied {
			return errors.New("probe stale update succeeded")
		}
		if err := probeRead(ctx, s, key, body, next); err != nil {
			return err
		}
		current = next
	}
	return probeOrder(ctx, s, node)
}

func probeBody(deleted bool) []byte {
	return fmt.Appendf(nil, `{"transition_id":"%s","deleted":%t}`, NewID(), deleted)
}

func probeRead(ctx context.Context, s Store, key string, expected []byte, version string) error {
	body, observed, err := s.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("probe readback: %w", err)
	}
	if observed != version || !bytes.Equal(body, expected) {
		return errors.New("probe readback body or version mismatch")
	}
	return nil
}

// probeOrder verifies ASCII lexical ordering across two sibling probe keys,
// required for safe early-stop alarm walks across R2, S3 and Azure.
func probeOrder(ctx context.Context, s Store, node ID) error {
	prefix := "meta/probes/" + node.String() + "/ord-" + NewID().String() + "/"
	keyA, keyB := prefix+"a", prefix+"b"
	for _, k := range []string{keyB, keyA} {
		v, created, err := s.PutIfAbsent(ctx, k, probeBody(true))
		if err != nil {
			return fmt.Errorf("probe order create: %w", err)
		}
		if !created || !validVersion(v) {
			return errors.New("probe order create: expected new version")
		}
	}
	items, err := s.List(ctx, prefix)
	if err != nil {
		return fmt.Errorf("probe order list: %w", err)
	}
	idxA, idxB := -1, -1
	for i, item := range items {
		switch item.Key {
		case keyA:
			idxA = i
		case keyB:
			idxB = i
		}
	}
	if idxA < 0 || idxB < 0 {
		return errors.New("probe order keys missing from list")
	}
	if idxA >= idxB {
		return errors.New("probe order violation: listing is not in ASCII lexical order")
	}
	return nil
}
