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
	"time"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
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
	Published  int64      `json:"published_ns,omitempty"`
	Size       int64      `json:"bytes,omitempty"`
	SourceHash string     `json:"source_sha256,omitempty"` // compacted snapshot only
}

func digest(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func (r reference) valid() bool {
	return r.Operation != (store.ID{}) && r.Epoch != 0 && r.Batch > 0 &&
		r.Published >= 0 && r.Size >= 0 && r.Size <= r.limit() &&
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
		r.Batch == batch.Batch && r.Published == batch.Published && r.Epoch >= batch.Epoch
}

func (m manifest) valid() bool {
	if m.Transition == (store.ID{}) || m.Generation == (store.ID{}) || m.Epoch == 0 ||
		(m.Deleted && m.Owner != (store.ID{})) {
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
		r.Head.Schema <= b.Head.Schema && r.Published <= b.Published &&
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
		prev.Published != 0 && prev.Published >= r.Published ||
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
	select {
	case s.p.restores <- struct{}{}:
		defer func() { <-s.p.restores }()
	case <-ctx.Done():
		return ctx.Err()
	}
	m := s.m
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
	return s.tracker.Restore(ctx, path, m.Latest.Head.Pos, func() (io.ReadCloser, error) {
		if len(chain) == 0 {
			return nil, io.EOF
		}
		r := chain[0]
		chain = chain[1:]
		return s.reader(ctx, r)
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
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.full() && s.compacting != nil {
		done := s.compacting
		s.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
		}
		s.mu.Lock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if s.full() && s.tracker != nil && !s.closed {
		if err := s.compact(ctx); err != nil {
			return err
		}
	}
	m := s.m
	if s.closed || !s.p.lease.live() || m.Latest.Head != base || next.Schema < base.Schema ||
		next.Schema > s.maxSchema || next.Pos.TXID <= base.Pos.TXID {
		return ErrFenced
	}
	if len(data) > store.MaxBatchBytes || s.full() {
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
	r := reference{Operation: store.NewID(), Epoch: m.Epoch, Batch: m.Latest.Batch + 1, Head: next, DataHash: digest(data), Size: int64(len(data))}
	key := r.key(s.key, m.Generation)
	if err := s.create(ctx, key, data); err != nil {
		return err
	}
	if r.Batch != 1 {
		parent, err := json.Marshal(m.Latest)
		if err != nil {
			return err
		}
		r.ParentHash = digest(parent)
		if err := s.create(ctx, parentKey(key), parent); err != nil {
			return err
		}
	}
	r.Published = max(time.Now().UnixNano(), m.Latest.Published+1)
	if r.Batch == 1 {
		m.Snapshot = r
	}
	m.Latest = r
	v, err := s.p.transition(ctx, s.key, &m, s.version)
	if err != nil {
		if errors.Is(err, store.ErrOutcomeUnknown) {
			s.attempted = &m
			if s.committed(ctx, r) {
				// Only this batch is proven; no further use of this session.
				return nil
			}
		}
		return classify(err)
	}
	s.m, s.version, s.tracker = m, v, tracker
	if r.Batch == 1 {
		s.snapshotBytes = r.Size
	} else {
		s.logBytes += r.Size
	}
	return nil
}

// Never infer failure from absence. Only an exact operation reachable from
// the authoritative generation proves success after supersession.
func (s *session) committed(ctx context.Context, want reference) bool {
	m, _, err := s.p.read(ctx, s.key)
	if err != nil || m.Generation != s.m.Generation {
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
