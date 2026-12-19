package durable

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// Pre-compaction manifests may contain this many references. New writes
// enforce a much shorter replay tail, not a lifetime batch count.
const maxSegment = 65536

type reference struct {
	Operation  store.ID   `json:"operation"`
	Epoch      uint64     `json:"epoch"`
	Batch      uint64     `json:"batch"`
	Head       actor.Head `json:"head"`
	DataHash   string     `json:"ltx_sha256"`
	ParentHash string     `json:"parent_sha256"`
	Started    int64      `json:"started_ns,omitempty"` // lower fence, never proof of publication
	Size       int64      `json:"bytes,omitempty"`
	SourceHash string     `json:"source_sha256,omitempty"` // compacted snapshot only
}

func digest(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func (r reference) valid() bool {
	return r.Operation != (store.ID{}) && r.Epoch != 0 && r.Batch > 0 &&
		r.Started >= 0 && r.Size >= 0 && r.Size <= r.limit() &&
		(r.SourceHash == "" || r.Batch > 1 && len(r.SourceHash) == 64 && r.Size > 0) &&
		uint64(r.Head.Pos.TXID) >= r.Batch && r.Head.Pos.PostApplyChecksum&ltx.ChecksumFlag != 0 &&
		len(r.DataHash) == 64 && ((r.Batch == 1 && r.ParentHash == "") || (r.Batch > 1 && len(r.ParentHash) == 64))
}

func (r reference) limit() int64 {
	if r.SourceHash != "" {
		return store.MaxSnapshotBytes
	}
	return store.MaxBatchBytes
}

func (r reference) covers(batch reference) bool {
	if r.Batch == 1 {
		return r == batch
	}
	body, err := json.Marshal(batch)
	return err == nil && r.SourceHash == digest(body) && r.Head == batch.Head &&
		r.Batch == batch.Batch && r.Started == batch.Started && r.Epoch >= batch.Epoch
}

func (m manifest) valid() bool {
	if m.Transition == (store.ID{}) || m.Generation == (store.ID{}) || m.Epoch == 0 ||
		(m.Deleted && m.Owner != (store.ID{})) {
		return false
	}
	if m.Format != 0 && m.Format != manifestFormatV2 {
		return false
	}
	if m.Format == manifestFormatV2 && !m.validJournal() {
		return false
	}
	if m.Latest == (reference{}) {
		return m.Snapshot == (reference{})
	}
	return validSegment(m.Snapshot, m.Latest, m.Epoch)
}

func validSegment(r, b reference, epoch uint64) bool {
	return b.valid() && b.SourceHash == "" && r.valid() && b.Epoch <= epoch && r.Epoch <= epoch &&
		(r.Batch == 1 || r.SourceHash != "") && b.Batch >= r.Batch && b.Batch-r.Batch < maxSegment &&
		r.Head.Schema <= b.Head.Schema && r.Started <= b.Started &&
		(r.Batch == b.Batch && r.covers(b) || r.Batch < b.Batch && r.Head.Pos.TXID < b.Head.Pos.TXID && r.Epoch <= b.Epoch)
}

func (r reference) key(k store.ActorKey, generation store.ID) string {
	tx := uint64(r.Head.Pos.TXID)
	if r.Batch == 1 || r.SourceHash != "" {
		return k.Snapshot(generation, r.Epoch, tx, r.Operation)
	}
	return k.Log(generation, r.Epoch, tx, r.Operation)
}

// Each log has an immutable, hash-bound pointer to its predecessor. Keep
// the .ltx bytes directly consumable by standard LTX tools.
func parentKey(key string) string { return strings.TrimSuffix(key, ".ltx") + ".json" }

func (p *Publisher) parent(ctx context.Context, k store.ActorKey, generation store.ID, r reference) (reference, error) {
	body, _, err := p.data.Get(ctx, parentKey(r.key(k, generation)))
	if err != nil {
		return reference{}, err
	}
	var prev reference
	if digest(body) != r.ParentHash || json.Unmarshal(body, &prev) != nil || !prev.valid() ||
		prev.SourceHash != "" || prev.Batch+1 != r.Batch || prev.Epoch > r.Epoch || prev.Head.Schema > r.Head.Schema ||
		prev.Started != 0 && prev.Started >= r.Started ||
		prev.Head.Pos.TXID >= r.Head.Pos.TXID {
		return reference{}, errors.New("invalid committed history link")
	}
	return prev, nil
}

type streamingStore interface {
	Open(context.Context, string) (io.ReadCloser, string, error)
}

func (p *Publisher) openBatch(ctx context.Context, key string) (io.ReadCloser, error) {
	if st, ok := p.data.(streamingStore); ok {
		r, _, err := st.Open(ctx, key)
		return r, err
	}
	data, _, err := p.data.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

type batchReader struct {
	io.Reader
	close func() error
}

func (r batchReader) Close() error { return r.close() }

func (s *session) restore(ctx context.Context, path string) error {
	ctx = telemetry.WithPurpose(ctx, "restore")
	select {
	case s.p.restores <- struct{}{}:
		defer func() { <-s.p.restores }()
	case <-ctx.Done():
		return ctx.Err()
	}
	m := s.m
	if m.Format == manifestFormatV2 {
		return s.restoreV2(ctx, path, m)
	}
	chain := make([]reference, m.Latest.Batch-m.Snapshot.Batch+1)
	for r := m.Latest; ; {
		if r.Batch == m.Snapshot.Batch {
			if !m.Snapshot.covers(r) {
				return errors.New("snapshot reference mismatch")
			}
			chain[0] = m.Snapshot
			break
		}
		chain[r.Batch-m.Snapshot.Batch] = r
		prev, err := s.p.parent(ctx, s.key, m.Generation, r)
		if err != nil {
			return err
		}
		r = prev
	}
	s.objectCount = len(chain)
	return s.tracker.Restore(ctx, path, m.Latest.Head.Pos, func() (io.ReadCloser, error) {
		if len(chain) == 0 {
			return nil, io.EOF
		}
		r := chain[0]
		chain = chain[1:]
		return s.reader(ctx, r)
	})
}

func (s *session) restoreV2(ctx context.Context, path string, m manifest) error {
	type resolved struct {
		ref reference
		raw []byte // non-nil when inline or unpacked from .seg
	}
	need := m.Latest.Batch - m.Snapshot.Batch + 1
	items := make([]resolved, need)
	seen := make([]bool, need)
	missingTail := int(need) - 1
	if m.Latest.Batch == m.Snapshot.Batch {
		items[0] = resolved{ref: m.Snapshot}
		seen[0] = true
	}
	fill := func(e journalEntry, raw []byte) error {
		if e.Ref.Batch < m.Snapshot.Batch || e.Ref.Batch > m.Latest.Batch {
			return nil
		}
		idx := e.Ref.Batch - m.Snapshot.Batch
		if seen[idx] {
			return nil
		}
		if e.Ref.Batch == m.Snapshot.Batch {
			if !m.Snapshot.covers(e.Ref) {
				return errors.New("snapshot reference mismatch")
			}
			items[0] = resolved{ref: m.Snapshot}
			seen[0] = true
			return nil
		}
		items[idx] = resolved{ref: e.Ref, raw: raw}
		seen[idx] = true
		missingTail--
		return nil
	}

	objs := 1 // snapshot
	for _, e := range m.Journal {
		var raw []byte
		if e.Inline {
			var err error
			raw, err = decompressEntry(e.rawData, e.Compressed, e.Ref.Size)
			if err != nil {
				return err
			}
		} else {
			objs++
		}
		if err := fill(e, raw); err != nil {
			return err
		}
	}
	segPtr := m.PrevSeg
	for missingTail > 0 && segPtr != nil && segPtr.MaxBatch > m.Snapshot.Batch {
		seg, err := s.p.readSegment(ctx, s.key, m.Generation, *segPtr)
		if err != nil {
			return err
		}
		objs++
		for _, e := range seg.Index.Entries {
			if err := fill(e, seg.Payloads[e.Ref.Batch]); err != nil {
				return err
			}
			if !e.Packed {
				objs++
			}
		}
		segPtr = seg.Index.PrevSeg
	}
	// If the v2 actor was bridged from a v1 legacy prefix, walk remaining .json links.
	for i := int(need) - 1; i >= 0; i-- {
		if seen[i] {
			continue
		}
		if i == int(need)-1 || !seen[i+1] {
			return errors.New("gap in journal recovery chain")
		}
		if i == 0 {
			if m.Snapshot.Batch == 1 {
				snapJSON, err := json.Marshal(m.Snapshot)
				if err != nil || digest(snapJSON) != items[1].ref.ParentHash {
					return errors.New("snapshot parent hash mismatch")
				}
			} else if items[1].ref.ParentHash != m.Snapshot.SourceHash {
				return errors.New("snapshot source hash mismatch")
			}
			items[0] = resolved{ref: m.Snapshot}
			seen[0] = true
			continue
		}
		prev, err := s.p.parent(ctx, s.key, m.Generation, items[i+1].ref)
		if err != nil {
			return err
		}
		items[i] = resolved{ref: prev}
		seen[i] = true
		objs++
	}
	// Verify ParentHash continuity across the entire resolved v2 chain.
	for i := 1; i < len(items); i++ {
		if i == 1 && m.Snapshot.SourceHash != "" {
			if items[i].ref.ParentHash != m.Snapshot.SourceHash {
				return errors.New("broken journal snapshot hash link")
			}
			continue
		}
		prevJSON, err := json.Marshal(items[i-1].ref)
		if err != nil || digest(prevJSON) != items[i].ref.ParentHash {
			return errors.New("broken journal parent hash chain")
		}
	}
	s.objectCount = objs
	return s.tracker.Restore(ctx, path, m.Latest.Head.Pos, func() (io.ReadCloser, error) {
		if len(items) == 0 {
			return nil, io.EOF
		}
		it := items[0]
		items = items[1:]
		return s.v2EntryReader(ctx, it.ref, it.raw)
	})
}

func (s *session) reader(ctx context.Context, r reference) (io.ReadCloser, error) {
	body, err := s.p.openBatch(ctx, r.key(s.key, s.m.Generation))
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	limited := &io.LimitedReader{R: body, N: r.limit() + 1}
	return batchReader{io.TeeReader(limited, h), func() error {
		err := body.Close()
		size := r.limit() + 1 - limited.N
		if limited.N == 0 || r.Size != 0 && size != r.Size || hex.EncodeToString(h.Sum(nil)) != r.DataHash || s.tracker.Pos() != r.Head.Pos {
			return errors.Join(err, ltx.ErrChecksumMismatch)
		}
		if r.Batch == s.m.Snapshot.Batch {
			s.snapshotBytes = size
		} else {
			s.logBytes += size
		}
		return err
	}}, nil
}

func (s *session) create(ctx context.Context, key string, data []byte) error {
	_, ok, err := store.PutIfSettled(ctx, s.p.data, key, data, "")
	if err != nil {
		return classify(err)
	}
	if !ok {
		return errors.New("immutable object already exists")
	}
	return nil
}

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

type stageItem struct {
	key     string
	data    []byte
	purpose string
}

func (s *session) stageParallel(ctx context.Context, items []stageItem) error {
	var active []stageItem
	for _, it := range items {
		if it.key != "" && len(it.data) > 0 {
			active = append(active, it)
		}
	}
	if len(active) == 0 {
		return nil
	}
	if len(active) == 1 {
		c := ctx
		if active[0].purpose != "" {
			c = telemetry.WithPurpose(ctx, active[0].purpose)
		}
		return s.create(c, active[0].key, active[0].data)
	}
	errs := make([]error, len(active))
	var wg sync.WaitGroup
	for i, it := range active {
		wg.Go(func() {
			c := ctx
			if it.purpose != "" {
				c = telemetry.WithPurpose(ctx, it.purpose)
			}
			errs[i] = s.create(c, it.key, it.data)
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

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
		trial := cloneManifest(m)
		trial.Latest = r
		if r.Batch == 1 {
			trial.Snapshot = r
		}
		trial.Journal = append(trial.Journal, entry)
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

// Never infer failure from absence. Only an exact operation reachable from
// the authoritative generation proves success after supersession.
func (s *session) committed(ctx context.Context, want reference) bool {
	m, _, err := s.p.read(telemetry.WithPurpose(ctx, "publish"), s.key)
	if err != nil || m.Generation != s.m.Generation {
		return false
	}
	if m.Format == manifestFormatV2 {
		for _, e := range m.Journal {
			if e.Ref == want {
				return true
			}
		}
		segPtr := m.PrevSeg
		horizon := time.Now().Add(-retention).UnixNano()
		for segPtr != nil && segPtr.MaxBatch >= want.Batch {
			seg, err := s.p.readSegment(ctx, s.key, m.Generation, *segPtr)
			if err != nil {
				return false
			}
			for _, e := range seg.Index.Entries {
				if e.Ref == want {
					return true
				}
				if e.Ref.Started != 0 && e.Ref.Started < horizon && e.Ref.Batch < want.Batch {
					return false
				}
			}
			segPtr = seg.Index.PrevSeg
		}
		return false
	}
	r := m.Latest
	for r.Batch > want.Batch {
		r, err = s.p.parent(ctx, s.key, m.Generation, r)
		if err != nil {
			return false
		}
	}
	return r == want
}
