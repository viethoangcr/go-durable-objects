package durable

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

func (s *session) publishV2Locked(ctx context.Context, m manifest, tracker *ltxlog.Tracker, base, next actor.Head, data []byte, release bool) error {
	pctx := telemetry.WithPurpose(ctx, "publish")
	// Stamp the previous head's in-memory observed_ns into the open journal (0 extra PUTs).
	if len(m.Journal) > 0 && s.confirmed != 0 {
		last := &m.Journal[len(m.Journal)-1]
		if last.Observed == 0 && s.confirmed >= last.Ref.Started {
			last.Observed = s.confirmed
		}
	}
	start := time.Now()
	startedNS := max(start.UnixNano(), s.confirmed+1)
	r := reference{
		Operation: store.NewID(),
		Epoch:     m.Epoch,
		Batch:     m.Latest.Batch + 1,
		Head:      next,
		DataHash:  digest(data),
		Started:   startedNS,
		Size:      int64(len(data)),
	}
	if r.Batch != 1 {
		prevJSON, err := json.Marshal(m.Latest)
		if err != nil {
			return err
		}
		r.ParentHash = digest(prevJSON)
	}
	// Decide whether to inline or spill externally.
	encoded, compressed := compressIfSmaller(data)
	inline := s.p.enableInline && r.Batch > 1 && len(encoded) <= inlineCandidateCap
	entry := journalEntry{Ref: r, Inline: inline, Compressed: compressed}
	if inline {
		entry.rawData = encoded
	}
	// Check if appending entry would overflow the 64 KiB manifest or 32-entry cap.
	var sealed *segRef
	if len(m.Journal) > 0 {
		trial := m
		trial.Latest = r
		if r.Batch == 1 {
			trial.Snapshot = r
		}
		trial.Journal = make([]journalEntry, len(m.Journal)+1)
		copy(trial.Journal, m.Journal)
		trial.Journal[len(m.Journal)] = entry
		sz, err := manifestEncodedSize(trial)
		if err != nil || sz > maxManifestBytes || len(trial.Journal) > maxJournalEntries {
			// Anti-thrash spill rule: if fewer than minSealEntries are open and
			// the new entry is inline, spill the new entry externally instead of sealing.
			if inline && len(m.Journal) < minSealEntries {
				inline = false
				entry.Inline, entry.Compressed, entry.rawData = false, false, nil
			} else {
				sr, err := s.sealOpenJournal(ctx, m)
				if err != nil {
					return err
				}
				sealed = &sr
				m.PrevSeg = sealed
				m.Journal = nil
			}
		}
	}
	// Prepare independent pre-CAS uploads (external .ltx and/or alarm hint).
	var extKey string
	var extData []byte
	if !inline {
		extKey = r.key(s.key, m.Generation)
		extData = data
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
		{key: extKey, data: extData},
		{key: hintKey, data: []byte(m.Transition.String()), purpose: "alarm"},
	}); err != nil {
		return err
	}
	installedSnap := s.prepared != nil
	if r.Batch == 1 {
		m.Snapshot = r
	} else if s.prepared != nil {
		m.Snapshot = *s.prepared
	}
	m.Latest = r
	m.Journal = append(m.Journal, entry)
	if release {
		m.Owner = store.ID{}
	}
	v, err := s.p.transition(pctx, s.key, &m, s.version)
	if err != nil {
		if errors.Is(err, store.ErrOutcomeUnknown) {
			att := cloneManifest(m)
			s.attempted = &att
			if s.committed(ctx, r) {
				return nil
			}
		}
		return classify(err)
	}
	// Record observed_ns in memory for piggybacking on the next CAS (0 extra PUTs).
	observed := max(r.Started, time.Now().UnixNano())
	s.m, s.version, s.tracker, s.confirmed = m, v, tracker, observed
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
		if !inline {
			s.objectCount++
		}
		if sealed != nil {
			s.objectCount++
		}
	}
	// If warm actor goes idle (and we are not releasing), emit one debounced .ack.
	if !release && s.p.idleConfirmDelay > 0 {
		snapRef := r
		gen := m.Generation
		s.idleAck = time.AfterFunc(s.p.idleConfirmDelay, func() {
			s.emitIdleAck(gen, snapRef, observed)
		})
	}
	return nil
}

func (s *session) emitIdleAck(gen store.ID, r reference, observed int64) {
	s.mu.Lock()
	if s.closed || s.released || s.m.Generation != gen || s.m.Latest != r {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = telemetry.WithPurpose(ctx, "confirm")
	proof := confirmation{observed, confirmationHash(r, observed)}
	key := confirmationKey(r.key(s.key, gen))
	_, _ = putJSON(ctx, s.p.data, key, proof, "")
}
