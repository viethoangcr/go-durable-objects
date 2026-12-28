package durable

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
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
	if s.m.Format != manifestFormatV2 && s.m.Latest.Started != 0 && s.confirmed == 0 && !s.closed && s.tracker != nil {
		if err := s.observeHead(ctx); err != nil {
			return err
		}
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
	if s.full() || !s.upgradedWrites() && m.Latest.Batch >= maxSegment {
		return actor.ErrOverloaded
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
	if m.Format == manifestFormatV2 {
		return s.publishV2Locked(ctx, m, tracker, base, next, data, release)
	}
	r := reference{Operation: store.NewID(), Epoch: m.Epoch, Batch: m.Latest.Batch + 1, Head: next, DataHash: digest(data), Size: int64(len(data))}
	key := r.key(s.key, m.Generation)
	pctx := telemetry.WithPurpose(ctx, "publish")
	// Prepare independent pre-CAS uploads and run them concurrently.
	var parentBytes []byte
	if r.Batch != 1 {
		var err error
		parentBytes, err = json.Marshal(m.Latest)
		if err != nil {
			return err
		}
		r.ParentHash = digest(parentBytes)
	}
	var hintKey string
	if next.Alarm != "" && next.Alarm != base.Alarm {
		h, ok := store.ParseHint(next.Alarm)
		if !ok || h.Actor != s.key || h.Generation != m.Generation {
			return ErrFenced
		}
		hintKey = next.Alarm
	}
	if err := s.stageParallel(pctx, []stageItem{
		{key: key, data: data},
		{key: parentKey(key), data: parentBytes},
		{key: hintKey, data: []byte(m.Transition.String()), purpose: "alarm"},
	}); err != nil {
		return err
	}
	start := time.Now()
	if s.upgradedWrites() {
		r.Started = max(start.UnixNano(), s.confirmed+1)
	} else {
		r.Size = 0 // retain #7's canonical manifest encoding
	}
	installedSnap := s.prepared != nil
	if r.Batch == 1 {
		m.Snapshot = r
	} else if s.prepared != nil {
		m.Snapshot = *s.prepared
	}
	m.Latest = r
	if release {
		m.Owner = store.ID{}
	}
	v, err := s.p.transition(pctx, s.key, &m, s.version)
	if err != nil {
		if errors.Is(err, store.ErrOutcomeUnknown) {
			att := cloneManifest(m)
			s.attempted = &att
			if s.committed(ctx, r) {
				// Only this batch is proven; no further use of this session.
				return nil
			}
		}
		return classify(err)
	}
	s.m, s.version, s.tracker = m, v, tracker
	if release {
		s.released = true
	}
	if base.Alarm != next.Alarm {
		s.p.retireHint(base.Alarm)
	}
	if installedSnap {
		s.snapshotBytes, s.logBytes, s.prepared, s.preparedLogs = m.Snapshot.Size, s.logBytes-s.preparedLogs, nil, 0
		if s.logBytes < 0 {
			s.logBytes = 0
		}
		s.objectCount = 1
	}
	if r.Batch == 1 {
		s.snapshotBytes = int64(len(data))
		s.objectCount = 1
	} else {
		s.logBytes += int64(len(data))
		s.objectCount++
	}
	if r.Started != 0 {
		// The CAS already proved success. A receipt outage disables time
		// selection, not strong reads. Repair before advancing this head.
		if err := s.confirm(ctx, start); err != nil {
			s.confirmed = 0
		}
	}
	return nil
}
