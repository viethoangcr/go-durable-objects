package durable

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/klauspost/compress/zstd"
	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

const (
	manifestFormatV2   = 2
	maxManifestBytes   = 64 << 10
	maxJournalEntries  = 32
	inlineCandidateCap = 12 << 10
	minSealEntries     = 4
	segmentMagic       = "GSEG"
	maxSegmentBytes    = store.MaxBatchBytes
)

var (
	zstdEnc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	zstdDec, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(store.MaxBatchBytes))
)

// segRef points to an immutable single-object sealed journal segment (.seg).
type segRef struct {
	Operation store.ID `json:"operation"`
	Epoch     uint64   `json:"epoch"`
	EndTXID   uint64   `json:"end_txid"`
	MaxBatch  uint64   `json:"max_batch"`
	SHA256    string   `json:"sha256"`
	Size      int64    `json:"bytes"`
}

func (sr segRef) valid() bool {
	return sr.Operation != (store.ID{}) && sr.Epoch != 0 && sr.EndTXID != 0 &&
		sr.MaxBatch != 0 && len(sr.SHA256) == 64 && sr.Size > 0 && sr.Size <= maxSegmentBytes
}

func (sr segRef) key(k store.ActorKey, gen store.ID) string {
	return k.Segment(gen, sr.Epoch, sr.EndTXID, sr.Operation)
}

// journalEntry stores a logical batch descriptor inside the manifest v2 open
// journal or a sealed .seg index. Physical payload storage is independent of
// the logical descriptor hash.
type journalEntry struct {
	Ref        reference `json:"ref"`
	Observed   int64     `json:"observed_ns,omitempty"`
	Inline     bool      `json:"inline,omitempty"`
	Packed     bool      `json:"packed,omitempty"`
	Compressed bool      `json:"zstd,omitempty"`
	Offset     uint32    `json:"offset,omitempty"`
	Length     uint32    `json:"length,omitempty"`
	rawData    []byte    // in-memory payload bytes when inline or packed
}

type segmentIndex struct {
	PrevSeg  *segRef        `json:"prev_seg,omitempty"`
	MinBatch uint64         `json:"min_batch"`
	MaxBatch uint64         `json:"max_batch"`
	MinTXID  uint64         `json:"min_txid"`
	MaxTXID  uint64         `json:"max_txid"`
	Entries  []journalEntry `json:"entries"`
}

type decodedSegment struct {
	Index    segmentIndex
	Payloads map[uint64][]byte // keyed by entry Ref.Batch
}

func cloneManifest(m manifest) manifest {
	if m.PrevSeg != nil {
		cp := *m.PrevSeg
		m.PrevSeg = &cp
	}
	if m.Journal != nil {
		m.Journal = slices.Clone(m.Journal)
	}
	return m
}

func manifestsEqual(a, b manifest) bool {
	ea, errA := encodeManifest(a)
	eb, errB := encodeManifest(b)
	return errA == nil && errB == nil && bytes.Equal(ea, eb)
}

func compressIfSmaller(raw []byte) ([]byte, bool) {
	if zstdEnc == nil || len(raw) < 256 {
		return raw, false
	}
	comp := zstdEnc.EncodeAll(raw, make([]byte, 0, len(raw)))
	if len(comp)+16 < len(raw) {
		return comp, true
	}
	return raw, false
}

func decompressEntry(data []byte, compressed bool, expectedLen int64) ([]byte, error) {
	if !compressed {
		return data, nil
	}
	if zstdDec == nil {
		return nil, errors.New("zstd decoder unavailable")
	}
	if expectedLen <= 0 || expectedLen > store.MaxBatchBytes {
		return nil, errors.New("invalid uncompressed entry length")
	}
	out, err := zstdDec.DecodeAll(data, make([]byte, 0, expectedLen))
	if err != nil {
		return nil, err
	}
	if int64(len(out)) != expectedLen {
		return nil, errors.New("zstd entry length mismatch")
	}
	return out, nil
}

// encodeManifest serializes v1 manifests as plain canonical JSON (preserving
// full wire compatibility) and v2 manifests as canonical JSON + "\n" + binary
// length-prefixed payload trailer.
func encodeManifest(m manifest) ([]byte, error) {
	if m.Format != manifestFormatV2 {
		return json.Marshal(m)
	}
	if m.Deleted {
		m.Journal = nil
		m.PrevSeg = nil
	}
	cp := m
	trailerLen := 0
	if len(m.Journal) > 0 {
		cp.Journal = slices.Clone(m.Journal)
		for i := range cp.Journal {
			e := &cp.Journal[i]
			if !e.Inline {
				e.Offset, e.Length, e.Compressed = 0, 0, false
				continue
			}
			if len(e.rawData) == 0 {
				return nil, errors.New("inline journal entry missing payload bytes")
			}
			e.Offset = uint32(trailerLen)
			e.Length = uint32(len(e.rawData))
			trailerLen += 4 + len(e.rawData)
		}
	}
	header, err := json.Marshal(cp)
	if err != nil {
		return nil, err
	}
	if trailerLen == 0 {
		return header, nil
	}
	out := make([]byte, 0, len(header)+1+trailerLen)
	out = append(out, header...)
	out = append(out, '\n')
	var hdr [4]byte
	for i := range cp.Journal {
		e := &cp.Journal[i]
		if !e.Inline {
			continue
		}
		binary.BigEndian.PutUint32(hdr[:], e.Length)
		out = append(out, hdr[:]...)
		out = append(out, e.rawData...)
	}
	return out, nil
}

// decodeManifest parses either a v1 plain JSON manifest or a v2 binary-framed
// manifest and verifies canonical encoding and all inline payload digests.
func decodeManifest(body []byte) (manifest, error) {
	header, trailer, hasTrailer := bytes.Cut(body, []byte{'\n'})
	var m manifest
	if err := json.Unmarshal(header, &m); err != nil {
		return manifest{}, err
	}
	if m.Format == 0 {
		if hasTrailer {
			return manifest{}, errors.New("unexpected trailer on v1 manifest")
		}
		canonical, err := json.Marshal(m)
		if err != nil || !bytes.Equal(body, canonical) || !m.valid() {
			return manifest{}, errors.New("invalid actor manifest")
		}
		return m, nil
	}
	if m.Format != manifestFormatV2 {
		return manifest{}, fmt.Errorf("unsupported manifest format %d", m.Format)
	}
	if len(body) > maxManifestBytes+16<<10 {
		return manifest{}, errors.New("oversized v2 manifest")
	}
	pos := 0
	for i := range m.Journal {
		e := &m.Journal[i]
		if !e.Inline {
			continue
		}
		if uint64(pos)+4 > uint64(len(trailer)) {
			return manifest{}, errors.New("truncated inline trailer length")
		}
		n := uint64(binary.BigEndian.Uint32(trailer[pos : pos+4]))
		pos += 4
		if uint64(pos-4) != uint64(e.Offset) || n != uint64(e.Length) || uint64(pos)+n > uint64(len(trailer)) {
			return manifest{}, errors.New("corrupt inline trailer framing")
		}
		end := pos + int(n)
		encoded := bytes.Clone(trailer[pos:end])
		pos = end
		raw, err := decompressEntry(encoded, e.Compressed, e.Ref.Size)
		if err != nil || digest(raw) != e.Ref.DataHash {
			return manifest{}, errors.New("inline payload digest or decode mismatch")
		}
		e.rawData = encoded
	}
	if pos != len(trailer) {
		return manifest{}, errors.New("trailing bytes in manifest binary trailer")
	}
	canonical, err := encodeManifest(m)
	if err != nil || !bytes.Equal(body, canonical) || !m.valid() {
		return manifest{}, errors.New("invalid v2 actor manifest")
	}
	return m, nil
}

func (m manifest) validJournal() bool {
	if m.PrevSeg != nil && !m.PrevSeg.valid() {
		return false
	}
	if len(m.Journal) > maxJournalEntries {
		return false
	}
	for i, e := range m.Journal {
		if !e.Ref.valid() || e.Ref.SourceHash != "" || e.Ref.Epoch > m.Epoch {
			return false
		}
		if e.Observed != 0 && e.Observed < e.Ref.Started {
			return false
		}
		if i > 0 {
			prev := m.Journal[i-1]
			if prev.Ref.Batch+1 != e.Ref.Batch || prev.Ref.Epoch > e.Ref.Epoch ||
				prev.Ref.Head.Schema > e.Ref.Head.Schema ||
				prev.Ref.Head.Pos.TXID >= e.Ref.Head.Pos.TXID {
				return false
			}
			prevJSON, err := json.Marshal(prev.Ref)
			if err != nil || digest(prevJSON) != e.Ref.ParentHash {
				return false
			}
		}
	}
	if len(m.Journal) > 0 && !m.Deleted && m.Latest != (reference{}) {
		last := m.Journal[len(m.Journal)-1].Ref
		if last != m.Latest {
			return false
		}
	}
	return true
}

func encodeSegment(idx segmentIndex, entries []journalEntry) ([]byte, error) {
	if len(entries) == 0 {
		return nil, errors.New("cannot seal empty segment")
	}
	payloadLen := 0
	cp := make([]journalEntry, len(entries))
	for i, e := range entries {
		if e.Inline || e.Packed {
			if len(e.rawData) == 0 {
				return nil, fmt.Errorf("missing payload for inline batch %d", e.Ref.Batch)
			}
			e.Inline = false
			e.Packed = true
			e.Offset = uint32(payloadLen)
			e.Length = uint32(len(e.rawData))
			payloadLen += len(e.rawData)
			e.rawData = nil
		} else {
			e.Offset, e.Length, e.Compressed = 0, 0, false
		}
		cp[i] = e
	}
	idx.Entries = cp
	idx.MinBatch = cp[0].Ref.Batch
	idx.MaxBatch = cp[len(cp)-1].Ref.Batch
	idx.MinTXID = uint64(cp[0].Ref.Head.Pos.TXID)
	idx.MaxTXID = uint64(cp[len(cp)-1].Ref.Head.Pos.TXID)
	header, err := json.Marshal(idx)
	if err != nil {
		return nil, err
	}
	total := 4 + 4 + len(header) + payloadLen
	if total > maxSegmentBytes {
		return nil, errors.New("sealed segment exceeds size limit")
	}
	out := make([]byte, 0, total)
	out = append(out, segmentMagic...)
	var hlen [4]byte
	binary.BigEndian.PutUint32(hlen[:], uint32(len(header)))
	out = append(out, hlen[:]...)
	out = append(out, header...)
	for i := range entries {
		if entries[i].Inline || entries[i].Packed {
			out = append(out, entries[i].rawData...)
		}
	}
	return out, nil
}

func decodeSegment(body []byte, expectedSHA string) (decodedSegment, error) {
	if expectedSHA != "" && digest(body) != expectedSHA {
		return decodedSegment{}, errors.New("segment SHA-256 mismatch")
	}
	if len(body) < 8 || string(body[:4]) != segmentMagic {
		return decodedSegment{}, errors.New("invalid segment magic")
	}
	hlen := int(binary.BigEndian.Uint32(body[4:8]))
	if hlen <= 0 || 8+hlen > len(body) {
		return decodedSegment{}, errors.New("invalid segment header length")
	}
	var idx segmentIndex
	if err := json.Unmarshal(body[8:8+hlen], &idx); err != nil {
		return decodedSegment{}, fmt.Errorf("decode segment header: %w", err)
	}
	if len(idx.Entries) == 0 || (idx.PrevSeg != nil && !idx.PrevSeg.valid()) {
		return decodedSegment{}, errors.New("invalid segment entries or prev_seg")
	}
	payloadArea := body[8+hlen:]
	payloads := make(map[uint64][]byte, len(idx.Entries))
	for i, e := range idx.Entries {
		if !e.Ref.valid() || e.Ref.SourceHash != "" {
			return decodedSegment{}, errors.New("invalid segment descriptor")
		}
		if i > 0 {
			prev := idx.Entries[i-1]
			if prev.Ref.Batch+1 != e.Ref.Batch || prev.Ref.Head.Pos.TXID >= e.Ref.Head.Pos.TXID {
				return decodedSegment{}, errors.New("non-contiguous segment entries")
			}
			prevJSON, err := json.Marshal(prev.Ref)
			if err != nil || digest(prevJSON) != e.Ref.ParentHash {
				return decodedSegment{}, errors.New("broken segment parent hash chain")
			}
		}
		if e.Packed {
			end := uint64(e.Offset) + uint64(e.Length)
			if end > uint64(len(payloadArea)) {
				return decodedSegment{}, errors.New("truncated packed segment payload")
			}
			encoded := bytes.Clone(payloadArea[e.Offset:end])
			raw, err := decompressEntry(encoded, e.Compressed, e.Ref.Size)
			if err != nil || digest(raw) != e.Ref.DataHash {
				return decodedSegment{}, errors.New("corrupt packed segment payload")
			}
			payloads[e.Ref.Batch] = raw
		}
	}
	if idx.MinBatch != idx.Entries[0].Ref.Batch || idx.MaxBatch != idx.Entries[len(idx.Entries)-1].Ref.Batch {
		return decodedSegment{}, errors.New("segment batch range mismatch")
	}
	return decodedSegment{Index: idx, Payloads: payloads}, nil
}

func (p *Publisher) readSegment(ctx context.Context, k store.ActorKey, gen store.ID, sr segRef) (decodedSegment, error) {
	if telemetry.Purpose(ctx) == "other" {
		ctx = telemetry.WithPurpose(ctx, "restore")
	}
	body, _, err := p.data.Get(ctx, sr.key(k, gen))
	if err != nil {
		return decodedSegment{}, err
	}
	if sr.Size != 0 && int64(len(body)) != sr.Size {
		return decodedSegment{}, errors.New("segment size mismatch")
	}
	return decodeSegment(body, sr.SHA256)
}

func (s *session) sealOpenJournal(ctx context.Context, m manifest) (segRef, error) {
	entries := m.Journal
	idx := segmentIndex{PrevSeg: m.PrevSeg}
	data, err := encodeSegment(idx, entries)
	if err != nil {
		return segRef{}, err
	}
	last := entries[len(entries)-1].Ref
	sr := segRef{
		Operation: store.NewID(),
		Epoch:     m.Epoch,
		EndTXID:   uint64(last.Head.Pos.TXID),
		MaxBatch:  last.Batch,
		SHA256:    digest(data),
		Size:      int64(len(data)),
	}
	sctx := telemetry.WithPurpose(ctx, "seal")
	if err := s.create(sctx, sr.key(s.key, m.Generation), data); err != nil {
		return segRef{}, err
	}
	// Read back and verify the newly written segment before installing it in CAS.
	if _, err := s.p.readSegment(sctx, s.key, m.Generation, sr); err != nil {
		return segRef{}, err
	}
	telemetry.JournalSealEntries.Observe(float64(len(entries)))
	return sr, nil
}

// buildManifestSize estimates the exact encoded byte size of m without
// allocating or copying the binary trailer.
func manifestEncodedSize(m manifest) (int, error) {
	if m.Format != manifestFormatV2 {
		b, err := json.Marshal(m)
		return len(b), err
	}
	if m.Deleted {
		m.Journal = nil
		m.PrevSeg = nil
	}
	cp := m
	trailerLen := 0
	if len(m.Journal) > 0 {
		cp.Journal = slices.Clone(m.Journal)
		for i := range cp.Journal {
			e := &cp.Journal[i]
			if !e.Inline {
				e.Offset, e.Length, e.Compressed = 0, 0, false
				continue
			}
			if len(e.rawData) == 0 {
				return 0, errors.New("inline journal entry missing payload bytes")
			}
			e.Offset = uint32(trailerLen)
			e.Length = uint32(len(e.rawData))
			trailerLen += 4 + len(e.rawData)
		}
	}
	header, err := json.Marshal(cp)
	if err != nil {
		return 0, err
	}
	if trailerLen == 0 {
		return len(header), nil
	}
	return len(header) + 1 + trailerLen, nil
}

// v2EntryReader returns a streaming ReadCloser for a resolved journalEntry.
func (s *session) v2EntryReader(ctx context.Context, r reference, raw []byte) (io.ReadCloser, error) {
	if raw != nil {
		if int64(len(raw)) != r.Size || digest(raw) != r.DataHash {
			return nil, ltx.ErrChecksumMismatch
		}
		return batchReader{bytes.NewReader(raw), func() error {
			if s.tracker.Pos() != r.Head.Pos {
				return ltx.ErrChecksumMismatch
			}
			if r.Batch == s.m.Snapshot.Batch {
				s.snapshotBytes = r.Size
			} else {
				s.logBytes += r.Size
			}
			return nil
		}}, nil
	}
	return s.reader(ctx, r)
}

// Ensure unused import guard isn't needed.
var _ = actor.Head{}
