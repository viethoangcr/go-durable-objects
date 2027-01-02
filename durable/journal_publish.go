package durable

import (
	"context"
	"encoding/json/v2"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// placement says where a batch goes. The manifest does not hold it yet.
type placement struct {
	entry          journalEntry
	sealed         bool     // the open journal moved to a segment
	supersededPrep *segRef  // prepared seg overwritten by a fallback sync seal
	body           []byte   // encoded manifest for the CAS, or nil to encode it then
	transition     store.ID // transition in body
}

// publishLocked commits one checked batch: name it, place it, stage its
// objects, then swap the manifest. Session state changes only after the CAS.
func (s *session) publishLocked(ctx context.Context, m manifest, tracker *ltxlog.Tracker, base, next actor.Head, data []byte, release bool) error {
	pctx := telemetry.WithPurpose(ctx, "publish")
	// Warm value-bound ref hashes on our exclusively owned copy so validation is O(N) once.
	if err := m.warmRefHashes(); err != nil {
		return err
	}
	// Stamp the previous head's in-memory observed_ns into the open journal (0 extra PUTs).
	if len(m.Journal) > 0 && s.confirmed != 0 {
		last := &m.Journal[len(m.Journal)-1]
		if last.Observed == 0 && s.confirmed >= last.Ref.Started {
			last.Observed = s.confirmed
		}
	}
	r, err := s.nextReference(&m, next, data)
	if err != nil {
		return err
	}
	pl, err := s.place(ctx, &m, r, data, release)
	if err != nil {
		return err
	}
	if err := s.stageBatch(pctx, &m, &pl.entry, base, data); err != nil {
		return err
	}
	v, err := s.commitBatch(pctx, &m, &pl, release)
	if err != nil {
		if errors.Is(err, store.ErrOutcomeUnknown) {
			att := cloneManifest(m)
			s.attempted = &att
			s.p.setAlarmTimer(next.Alarm) // it may be saved: its delivery finds out
			if s.committed(ctx, r) {
				// r is new in this CAS, so the CAS landed. With release it also
				// cleared the owner: any owner now is a successor, not ours to clear.
				s.released = release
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
		s.p.alarmReplaced(base.Alarm, next.Alarm)
	}
	s.countBatch(&pl)
	now := time.Now()
	ackWait := s.ackDelay(now)
	// If a warm actor with history goes idle (and we are not releasing), emit one debounced .ack.
	if !release && ackWait > 0 && s.p.keeps(m, now) > 0 {
		snapRef := r // only a batch that starts the timer pays for the closure's copy
		gen := m.Generation
		s.idleAck = time.AfterFunc(ackWait, func() {
			s.emitIdleAck(gen, snapRef, observed)
		})
	}
	// Start sealing the open journal prefix in the background before the next
	// commit hits the 32-entry or 64 KiB cap.
	if !release && s.shouldPreSeal(s.m) {
		s.startPreSeal(s.m, observed)
	}
	return nil
}

func (s *session) discardPreparedSeg() {
	if s.preparedSeg == nil {
		return
	}
	key := s.preparedSeg.sr.key(s.key, s.m.Generation)
	s.preparedSeg = nil
	s.deleteSoon(key)
}

func (s *session) shouldPreSeal(m manifest) bool {
	if s.p.maintCtx == nil || s.p.window == 0 || s.sealing != nil || s.preparedSeg != nil || s.prepared != nil || s.closed || s.released || len(m.Journal) < minSealEntries {
		return false
	}
	if m.Journal[len(m.Journal)-1].Ref.Batch <= m.Snapshot.Batch {
		return false
	}
	headroom := 8
	if s.ewmaGap > 0 && s.sealRTT > 0 {
		headroom = min(12, max(4, int(math.Ceil(float64(s.sealRTT)/float64(s.ewmaGap)))))
	}
	if len(m.Journal) >= maxJournalEntries-headroom {
		return true
	}
	sz, err := manifestEncodedSize(m)
	return err == nil && sz >= (maxManifestBytes*3)/4
}

func (s *session) startPreSeal(m manifest, observed int64) {
	entries := slices.Clone(m.Journal)
	for i := range entries {
		if entries[i].Inline {
			entries[i].rawData = slices.Clone(entries[i].rawData)
		}
	}
	if last := &entries[len(entries)-1]; last.Observed == 0 && observed >= last.Ref.Started {
		last.Observed = observed
	}
	var prevCopy *segRef
	if m.PrevSeg != nil {
		cp := *m.PrevSeg
		prevCopy = &cp
	}
	var earlier []segRef
	for _, sr := range s.segments {
		if sr.MaxBatch > m.Snapshot.Batch {
			earlier = append(earlier, sr)
		}
	}
	// Reserve a slot non-blockingly before spawning, leaving at least half of
	// p.uploads available for foreground commits.
	if cap(s.p.uploads) > 1 && len(s.p.uploads) >= cap(s.p.uploads)/2 {
		return
	}
	select {
	case s.p.uploads <- struct{}{}:
	default:
		return
	}
	gen, epoch := m.Generation, m.Epoch
	lastRef := entries[len(entries)-1].Ref
	done := make(chan struct{})
	s.sealing = done
	ctx := s.p.maintCtx
	s.p.workers.Go(func() {
		start := time.Now()
		sr, err := s.sealEntries(ctx, gen, epoch, prevCopy, earlier, entries)
		elapsed := time.Since(start)
		<-s.p.uploads
		s.mu.Lock()
		defer s.mu.Unlock()
		close(done)
		s.sealing = nil
		if err != nil {
			return
		}
		s.recordSealRTT(elapsed)
		if s.closed || s.released || s.tracker == nil || s.m.Generation != gen || s.m.Epoch != epoch || !sameSegRef(s.m.PrevSeg, prevCopy) || lastRef.Batch <= s.m.Snapshot.Batch || matchJournalPrefix(s.m.Journal, lastRef) <= 0 {
			s.deleteSoon(sr.key(s.key, gen))
			return
		}
		s.preparedSeg = &preparedSeal{sr: sr, maxBatch: lastRef.Batch, lastRef: lastRef, prevSeg: prevCopy}
	})
}

func matchJournalPrefix(journal []journalEntry, lastRef reference) int {
	for i := range journal {
		if journal[i].Ref == lastRef {
			return i + 1
		}
	}
	return 0
}

// ackDelay updates the session's commit-cadence EWMA and returns the adaptive
// idle .ack delay clamped to [base, min(60s, 30*base)].
func (s *session) ackDelay(now time.Time) time.Duration {
	if !s.lastCommit.IsZero() {
		gap := max(time.Duration(0), now.Sub(s.lastCommit))
		if s.ewmaGap == 0 {
			s.ewmaGap = gap
		} else {
			s.ewmaGap = (7*s.ewmaGap + 3*gap) / 10
		}
	}
	s.lastCommit = now
	base := s.p.idleConfirmDelay
	if base <= 0 || s.ewmaGap == 0 {
		return base
	}
	maxDelay := min(60*time.Second, 30*base)
	return min(maxDelay, max(base, 3*s.ewmaGap))
}

// nextReference names the batch that follows m.Latest and links it to that batch.
func (s *session) nextReference(m *manifest, next actor.Head, data []byte) (reference, error) {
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
		if len(m.Journal) > 0 && m.Journal[len(m.Journal)-1].Ref == m.Latest {
			ph, err := m.Journal[len(m.Journal)-1].canonicalRefHash()
			if err != nil {
				return reference{}, err
			}
			r.ParentHash = ph
		} else {
			prevJSON, err := json.Marshal(m.Latest)
			if err != nil {
				return reference{}, err
			}
			r.ParentHash = digest(prevJSON)
		}
	}
	return r, nil
}

// place decides whether to inline the batch or spill it externally. If the open
// journal has no room, it spills the batch or seals the journal and empties it in m.
func (s *session) place(ctx context.Context, m *manifest, r reference, data []byte, release bool) (placement, error) {
	encoded, compressed := compressIfSmaller(data)
	inline := s.p.enableInline && r.Batch > 1 && len(encoded) <= inlineCandidateCap
	pl := placement{entry: journalEntry{Ref: r, Inline: inline, Compressed: compressed}}
	if inline {
		pl.entry.rawData = encoded
	}
	if len(m.Journal) == 0 || s.tryAppend(m, &pl, release) {
		return pl, nil
	}
	// Try installing a background pre-sealed prefix before falling back to a
	// synchronous seal on the hot commit path.
	var prepSeg *segRef
	if s.preparedSeg != nil {
		prep := s.preparedSeg
		if sameSegRef(m.PrevSeg, prep.prevSeg) {
			if cut := matchJournalPrefix(m.Journal, prep.lastRef); cut > 0 {
				// Clear before commitBatch so an ErrOutcomeUnknown CAS followed by Close
				// can never delete a segment that has entered a manifest CAS.
				s.preparedSeg = nil
				sr := prep.sr
				m.PrevSeg = &sr
				m.Journal = slices.Clone(m.Journal[cut:])
				pl.sealed = true
				if len(m.Journal) == 0 || s.tryAppend(m, &pl, release) {
					return pl, nil
				}
				// Hold until we know whether we fall back to a synchronous seal; an
				// anti-thrash external spill keeps m.PrevSeg = &sr directly.
				prepSeg = &sr
			} else {
				s.discardPreparedSeg()
			}
		} else {
			s.discardPreparedSeg()
		}
	}
	// Anti-thrash spill rule: if fewer than minSealEntries are open and
	// the new entry is inline, spill the new entry externally instead of sealing.
	if inline && len(m.Journal) < minSealEntries {
		pl.entry.Inline, pl.entry.Compressed, pl.entry.rawData = false, false, nil
		return pl, nil
	}
	pl.supersededPrep = prepSeg
	sr, err := s.sealOpenJournal(ctx, *m)
	if err != nil {
		return placement{}, err
	}
	pl.sealed = true
	m.PrevSeg = &sr
	m.Journal = nil
	return pl, nil
}

// tryAppend reports whether appending the entry stays within the 64 KiB manifest and 32-entry cap.
// When it fits without sealing, spilling, releasing, or installing a snapshot,
// keep the exact encoded buffer for the CAS PUT to avoid marshaling twice.
func (s *session) tryAppend(m *manifest, pl *placement, release bool) bool {
	if len(m.Journal)+1 > maxJournalEntries {
		return false
	}
	var trialEntries [maxJournalEntries]journalEntry
	r := pl.entry.Ref
	trial := *m
	trial.Transition = store.NewID()
	trial.Latest = r
	if r.Batch == 1 {
		trial.Snapshot = r
	}
	trial.Journal = trialEntries[:len(m.Journal)+1]
	copy(trial.Journal, m.Journal)
	trial.Journal[len(m.Journal)] = pl.entry
	if release || s.prepared != nil || r.Batch == 1 {
		size, err := manifestEncodedSize(trial)
		return err == nil && size <= maxManifestBytes
	}
	body, err := encodeManifest(trial)
	if err != nil || len(body) > maxManifestBytes {
		return false
	}
	pl.body, pl.transition = body, trial.Transition
	return true
}

// stageBatch uploads what must exist before the CAS: an external .ltx and/or an
// alarm hint. The hint holds the transition that m still has from the last CAS.
func (s *session) stageBatch(ctx context.Context, m *manifest, e *journalEntry, base actor.Head, data []byte) error {
	var extKey string
	var extData []byte
	if !e.Inline {
		extKey = e.Ref.key(s.key, m.Generation)
		extData = data
	}
	next := e.Ref.Head
	var hintKey string
	if next.Alarm != "" && next.Alarm != base.Alarm {
		h, ok := store.ParseHint(next.Alarm)
		if !ok || h.Actor != s.key || h.Generation != m.Generation {
			return ErrFenced
		}
		hintKey = next.Alarm
	}
	return s.stageParallel(ctx, []stageItem{
		{key: extKey, data: extData},
		{key: hintKey, data: []byte(m.Transition.String()), purpose: "alarm"},
	})
}

// commitBatch adds the placed batch to m and swaps the manifest in one CAS.
// If the outcome is unknown, m is exactly what was sent.
func (s *session) commitBatch(ctx context.Context, m *manifest, pl *placement, release bool) (string, error) {
	r := pl.entry.Ref
	if r.Batch == 1 {
		m.Snapshot = r
	} else if s.prepared != nil {
		m.Snapshot = *s.prepared
	}
	m.Latest = r
	m.Journal = append(m.Journal, pl.entry)
	if release {
		m.Owner = store.ID{}
	}
	if pl.body != nil {
		m.Transition = pl.transition
		return s.p.transitionEncoded(ctx, s.key, m, pl.body, s.version)
	}
	return s.p.transition(ctx, s.key, m, s.version)
}

// countBatch adds the committed batch to the sizes that decide when to compact.
func (s *session) countBatch(pl *placement) {
	if s.prepared != nil {
		s.snapshotInstalled(s.m.Snapshot.Size, s.preparedLogs)
		s.prepared, s.preparedLogs = nil, 0
	}
	if r := pl.entry.Ref; !pl.entry.Inline {
		s.remember(r.Batch, r.key(s.key, s.m.Generation))
	}
	if pl.entry.Ref.Batch == 1 {
		s.snapshotBytes = pl.entry.Ref.Size
		s.objectCount = 1
		return
	}
	s.logBytes += pl.entry.Ref.Size
	if !pl.entry.Inline {
		s.objectCount++
	}
	if pl.supersededPrep != nil {
		s.segments = slices.Insert(s.segments, 0, *pl.supersededPrep)
		s.remember(pl.supersededPrep.MaxBatch, pl.supersededPrep.key(s.key, s.m.Generation))
		s.objectCount++
	}
	if pl.sealed {
		s.segments = slices.Insert(s.segments, 0, *s.m.PrevSeg)
		s.remember(s.m.PrevSeg.MaxBatch, s.m.PrevSeg.key(s.key, s.m.Generation))
		s.objectCount++
	}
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
