package durable

import (
	"bytes"
	"context"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func (s *session) Publish(ctx context.Context, base, next actor.Head, data []byte) error {
	return s.publish(ctx, base, next, data, false)
}

// PublishAndRelease atomically publishes the final batch and clears ownership
// in one manifest CAS PUT, avoiding back-to-back writes on drain or eviction.
func (s *session) PublishAndRelease(ctx context.Context, base, next actor.Head, data []byte) error {
	return s.publish(ctx, base, next, data, true)
}

func (s *session) publish(ctx context.Context, base, next actor.Head, data []byte, release bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idleAck != nil {
		s.idleAck.Stop()
		s.idleAck = nil
	}
	if len(data) > store.MaxBatchBytes {
		return actor.ErrOverloaded
	}
	// A preceding in-flight group may have filled the tail while this
	// group was speculating. Never extend the bound in that race.
	if s.full() {
		if err := s.makeRoom(ctx); err != nil {
			return err
		}
	}
	m := cloneManifest(s.m)
	if s.closed || s.released || !s.p.lease.live() || m.Latest.Head != base || next.Schema < base.Schema ||
		next.Schema > s.maxSchema || next.Pos.TXID <= base.Pos.TXID {
		return ErrFenced
	}
	if s.full() {
		return actor.ErrOverloaded
	}
	if err := s.p.schemaGuard(s.key).record(ctx, int(next.Schema)); err != nil {
		return classify(err)
	}
	select {
	case s.p.uploads <- struct{}{}:
		defer func() { <-s.p.uploads }()
	case <-ctx.Done():
		return ctx.Err()
	}
	tracker := s.tracker
	if tracker == nil || tracker.Pos() != base.Pos {
		return ErrFenced
	}
	// A failed verification or publication must discard the speculative
	// tracker. Only the exact successful CAS can promote it to the next base.
	s.tracker = nil
	if err := tracker.Apply(ctx, s.image, bytes.NewReader(data), next.Pos); err != nil {
		return err
	}
	return s.publishLocked(ctx, m, tracker, base, next, data, release)
}
