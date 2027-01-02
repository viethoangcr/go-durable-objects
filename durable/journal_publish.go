package durable

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"slices"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// placement says where a batch goes. The manifest does not hold it yet.
type placement struct {
	entry      journalEntry
	seals      []sealed // the segments that the open journal moved to, oldest first
	body       []byte   // encoded manifest for the CAS, or nil to encode it then
	transition store.ID // transition in body
}

// sealed is a segment and the part of the open journal that it holds.
type sealed struct {
	segRef
	entries []journalEntry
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
	if s.p.maintCtx == nil || s.sealing || s.preparedSeg != nil || s.prepared != nil || s.closed || s.released || len(m.Journal) < minSealEntries {
		return false
	}
	if m.Journal[len(m.Journal)-1].Ref.Batch <= m.Snapshot.Batch {
		return false
	}
	headroom := s.p.journalEntries / 4
	if s.saves < headroom {
		return false // an actor that soon sleeps again would throw the segment away
	}
	if len(m.Journal) >= s.p.journalEntries-headroom || packedBytes(m.Journal) >= maxPackedBytes*3/4 {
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
	s.sealing = true
	ctx := s.p.maintCtx
	s.p.workers.Go(func() {
		sr, err := s.sealEntries(ctx, gen, epoch, prevCopy, earlier, entries)
		<-s.p.uploads
		s.mu.Lock()
		defer s.mu.Unlock()
		s.sealing = false
		if err != nil {
			return
		}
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

// ackDelay returns how long to wait for the next save before this one gets an .ack. The next
// save confirms this one for free, so wait for it if it usually comes within a minute.
func (s *session) ackDelay(now time.Time) time.Duration {
	base := s.p.idleConfirmDelay
	maxDelay := min(60*time.Second, 30*base)
	if !s.lastCommit.IsZero() {
		// One long break must not outweigh many short gaps.
		gap := min(max(0, now.Sub(s.lastCommit)), 2*maxDelay)
		if s.ewmaGap == 0 {
			s.ewmaGap = gap
		} else {
			s.ewmaGap = (7*s.ewmaGap + 3*gap) / 10
		}
	}
	s.lastCommit = now
	if base <= 0 || s.ewmaGap*3/2 > maxDelay {
		return base // the wait would only make the confirmation late
	}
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
	} else if r.Batch > 1 {
		pl.entry.rawData = s.hold(data)
	}
	if len(m.Journal) == 0 || s.tryAppend(m, &pl, release) {
		return pl, nil
	}
	// Try installing a background pre-sealed prefix before falling back to a
	// synchronous seal on the hot commit path.
	if s.preparedSeg != nil {
		prep := s.preparedSeg
		if sameSegRef(m.PrevSeg, prep.prevSeg) {
			if cut := matchJournalPrefix(m.Journal, prep.lastRef); cut > 0 {
				// Clear before commitBatch so an ErrOutcomeUnknown CAS followed by Close
				// can never delete a segment that has entered a manifest CAS.
				s.preparedSeg = nil
				sr := prep.sr
				m.PrevSeg = &sr
				pl.seals = append(pl.seals, sealed{sr, m.Journal[:cut]})
				m.Journal = slices.Clone(m.Journal[cut:])
				if len(m.Journal) == 0 || s.tryAppend(m, &pl, release) {
					return pl, nil
				}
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
		pl.entry.Inline, pl.entry.Compressed, pl.entry.rawData = false, false, s.hold(data)
		return pl, nil
	}
	sr, err := s.sealOpenJournal(ctx, *m)
	if err != nil {
		return placement{}, err
	}
	pl.seals = append(pl.seals, sealed{sr, m.Journal})
	m.PrevSeg = &sr
	m.Journal = nil
	return pl, nil
}

// tryAppend reports whether appending the entry stays within the 64 KiB manifest and 32-entry cap.
// When it fits without sealing, spilling, releasing, or installing a snapshot,
// keep the exact encoded buffer for the CAS PUT to avoid marshaling twice.
func (s *session) tryAppend(m *manifest, pl *placement, release bool) bool {
	if len(m.Journal)+1 > s.p.journalEntries || packedBytes(m.Journal)+pl.entry.Ref.Size > maxPackedBytes {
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

// hold keeps a copy of a batch that gets its own file, so that the next segment can pack it.
func (s *session) hold(data []byte) []byte {
	if len(data) > maxPackedFile || s.p.held.Load() > maxHeldBytes {
		return nil
	}
	return bytes.Clone(data)
}

// countHeld updates how much memory the open journal holds.
func (s *session) countHeld(journal []journalEntry) {
	var n int64
	for _, e := range journal {
		if !e.Inline {
			n += int64(len(e.rawData))
		}
	}
	s.p.held.Add(n - s.held)
	s.held = n
}

// packed accounts for the files that a new segment replaces, and deletes them. Call it only
// after the CAS that installed the segment is known to have succeeded. A delete that fails is
// not repeated: the reminder of the next snapshot finds the file.
func (s *session) packed(sr sealed) {
	s.segments = slices.Insert(s.segments, 0, sr.segRef)
	s.remember(sr.MaxBatch, sr.key(s.key, s.m.Generation))
	s.objectCount++
	s.storedBytes += sr.Size
	if sr.MaxBatch <= s.frozenBatch {
		s.frozen.storedBytes += sr.Size
	}
	for _, e := range sr.entries {
		if e.rawData == nil {
			continue
		}
		if e.Ref.Batch > s.m.Snapshot.Batch { // or the snapshot took it off
			s.storedBytes -= e.stored()
			if e.Ref.Batch <= s.frozenBatch {
				s.frozen.storedBytes -= e.stored()
			}
		}
		if !e.Inline {
			key := e.Ref.key(s.key, s.m.Generation)
			s.objects = slices.DeleteFunc(s.objects, func(o object) bool { return o.key == key })
			s.deleteSoon(key)
		}
	}
}

// stored is what a restore reads for an entry that is not in a segment.
func (e journalEntry) stored() int64 {
	if e.Inline {
		return int64(len(e.rawData))
	}
	return e.Ref.Size
}

func (s *session) countStored(e journalEntry) {
	if e.Ref.Batch > s.m.Snapshot.Batch {
		s.storedBytes += e.stored()
	}
}

// countBatch adds the committed batch to the sizes that decide when to compact.
func (s *session) countBatch(pl *placement) {
	s.saves++
	if s.prepared != nil {
		s.snapshotInstalled(s.m.Snapshot.Size)
		s.prepared = nil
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
	s.storedBytes += pl.entry.stored()
	// The next segment takes in what the journal holds.
	if pl.entry.rawData == nil {
		s.objectCount++
	}
	for _, sr := range pl.seals {
		s.packed(sr)
	}
	s.countHeld(s.m.Journal)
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
