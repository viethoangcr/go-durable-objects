package durable

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/actor"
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
	Started    int64      `json:"started_ns,omitzero"` // lower fence, never proof of publication
	Size       int64      `json:"bytes,omitzero"`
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
