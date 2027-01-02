package durable

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

const (
	manifestFormat       = 3
	maxManifestBytes     = 64 << 10
	maxManifestWireBytes = maxManifestBytes + 16<<10
	maxJournalEntries    = 32
	inlineCandidateCap   = 24 << 10 // stores bill PUTs, not bytes; above this, maxManifestBytes is the limit
	minSealEntries       = 4
	segmentMagic         = "GSEG"
	maxSegmentBytes      = store.MaxBatchBytes
	maxPackedBytes       = store.MaxBatchBytes // in one segment, before compression
	maxPackedFile        = 1 << 20             // a larger batch keeps its own file
	maxHeldBytes         = 64 << 20            // memory of the node for files that the next segment packs
)

var manifestBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 8<<10)
		return &b
	},
}

func acquireManifestBuf() *[]byte {
	return manifestBufPool.Get().(*[]byte)
}

func releaseManifestBuf(bp *[]byte, buf []byte) {
	if cap(buf) <= maxManifestWireBytes {
		*bp = buf[:0]
		manifestBufPool.Put(bp)
	}
}

var (
	zstdEnc, _    = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	segmentEnc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	zstdDec, _    = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(store.MaxBatchBytes))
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

// journalEntry stores a logical batch descriptor inside the open journal or
// a sealed .seg index. Physical payload storage is independent of
// the logical descriptor hash.
type journalEntry struct {
	Ref        reference `json:"ref"`
	Observed   int64     `json:"observed_ns,omitzero"`
	Inline     bool      `json:"inline,omitzero"`
	Packed     bool      `json:"packed,omitzero"`
	Compressed bool      `json:"zstd,omitzero"`
	Offset     uint32    `json:"offset,omitzero"`
	Length     uint32    `json:"length,omitzero"`
	rawData    []byte    // payload bytes when inline, or to pack a batch that has its own file
	refHash    string    // cached SHA-256 hex of canonical JSON(Ref) when hashedRef == Ref
	hashedRef  reference // exact Ref value bound to refHash
}

const hexDigits = "0123456789abcdef"

func appendJSONStr(dst []byte, s string) []byte {
	dst, _ = jsontext.AppendQuote(dst, s)
	return dst
}

func appendJSONID(dst []byte, id store.ID) []byte {
	var buf [34]byte
	buf[0] = '"'
	for i, b := range id {
		buf[1+2*i] = hexDigits[b>>4]
		buf[2+2*i] = hexDigits[b&0x0f]
	}
	buf[33] = '"'
	return append(dst, buf[:]...)
}

func appendJSONHex64(dst []byte, v uint64) []byte {
	var buf [18]byte
	buf[0] = '"'
	for i := 15; i >= 0; i-- {
		buf[1+i] = hexDigits[v&0x0f]
		v >>= 4
	}
	buf[17] = '"'
	return append(dst, buf[:]...)
}

func appendJSONReference(dst []byte, r reference) []byte {
	dst = append(dst, `{"operation":`...)
	dst = appendJSONID(dst, r.Operation)
	dst = append(dst, `,"epoch":`...)
	dst = strconv.AppendUint(dst, r.Epoch, 10)
	dst = append(dst, `,"batch":`...)
	dst = strconv.AppendUint(dst, r.Batch, 10)
	dst = append(dst, `,"head":{"Pos":{"TXID":`...)
	dst = appendJSONHex64(dst, uint64(r.Head.Pos.TXID))
	dst = append(dst, `,"PostApplyChecksum":`...)
	dst = appendJSONHex64(dst, uint64(r.Head.Pos.PostApplyChecksum))
	dst = append(dst, `},"Schema":`...)
	dst = strconv.AppendUint(dst, uint64(r.Head.Schema), 10)
	if r.Head.Alarm != "" {
		dst = append(dst, `,"alarm":`...)
		dst = appendJSONStr(dst, r.Head.Alarm)
	}
	dst = append(dst, `},"ltx_sha256":`...)
	dst = appendJSONStr(dst, r.DataHash)
	dst = append(dst, `,"parent_sha256":`...)
	dst = appendJSONStr(dst, r.ParentHash)
	if r.Started != 0 {
		dst = append(dst, `,"started_ns":`...)
		dst = strconv.AppendInt(dst, r.Started, 10)
	}
	if r.Size != 0 {
		dst = append(dst, `,"bytes":`...)
		dst = strconv.AppendInt(dst, r.Size, 10)
	}
	if r.SourceHash != "" {
		dst = append(dst, `,"source_sha256":`...)
		dst = appendJSONStr(dst, r.SourceHash)
	}
	return append(dst, '}')
}

func appendJSONSegRef(dst []byte, sr segRef) []byte {
	dst = append(dst, `{"operation":`...)
	dst = appendJSONID(dst, sr.Operation)
	dst = append(dst, `,"epoch":`...)
	dst = strconv.AppendUint(dst, sr.Epoch, 10)
	dst = append(dst, `,"end_txid":`...)
	dst = strconv.AppendUint(dst, sr.EndTXID, 10)
	dst = append(dst, `,"max_batch":`...)
	dst = strconv.AppendUint(dst, sr.MaxBatch, 10)
	dst = append(dst, `,"sha256":`...)
	dst = appendJSONStr(dst, sr.SHA256)
	dst = append(dst, `,"bytes":`...)
	dst = strconv.AppendInt(dst, sr.Size, 10)
	return append(dst, '}')
}

func appendJSONJournalEntry(dst []byte, e journalEntry, inline bool, compressed bool, offset, length uint32) []byte {
	dst = append(dst, `{"ref":`...)
	dst = appendJSONReference(dst, e.Ref)
	if e.Observed != 0 {
		dst = append(dst, `,"observed_ns":`...)
		dst = strconv.AppendInt(dst, e.Observed, 10)
	}
	if inline {
		dst = append(dst, `,"inline":true`...)
	}
	if e.Packed {
		dst = append(dst, `,"packed":true`...)
	}
	if compressed {
		dst = append(dst, `,"zstd":true`...)
	}
	if offset != 0 {
		dst = append(dst, `,"offset":`...)
		dst = strconv.AppendUint(dst, uint64(offset), 10)
	}
	if length != 0 {
		dst = append(dst, `,"length":`...)
		dst = strconv.AppendUint(dst, uint64(length), 10)
	}
	return append(dst, '}')
}

func (e *journalEntry) canonicalRefHash() (string, error) {
	if e.refHash != "" && e.hashedRef == e.Ref {
		return e.refHash, nil
	}
	var stack [512]byte
	b := appendJSONReference(stack[:0], e.Ref)
	h := digest(b)
	e.refHash = h
	e.hashedRef = e.Ref
	return h, nil
}

// warmRefHashes populates value-bound refHash caches on an exclusively owned
// manifest's open journal entries so subsequent validJournal() checks are O(1)
// per entry. Call only under exclusive ownership (e.g. session.mu).
func (m *manifest) warmRefHashes() error {
	for i := range m.Journal {
		if _, err := m.Journal[i].canonicalRefHash(); err != nil {
			return err
		}
	}
	return nil
}

type segmentIndex struct {
	PrevSeg *segRef `json:"prev_seg,omitzero"`
	// Earlier lists the segments, newest first, that the snapshot in use did not
	// cover. It only tells a restore what to read ahead: PrevSeg is the chain.
	Earlier  []segRef       `json:"earlier,omitempty"`
	MinBatch uint64         `json:"min_batch"`
	MaxBatch uint64         `json:"max_batch"`
	MinTXID  uint64         `json:"min_txid"`
	MaxTXID  uint64         `json:"max_txid"`
	Entries  []journalEntry `json:"entries"`
}

type decodedSegment struct {
	Index segmentIndex
	frame []byte // the packed batches, one after the other, as one zstd frame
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

// encodeManifest serializes m as canonical JSON + "\n" + binary length-prefixed
// payload trailer. The returned slice is freshly allocated and owned by the
// caller.
func encodeManifest(m manifest) ([]byte, error) {
	return encodeManifestInto(m, nil)
}

// encodeManifestInto serializes m using dst as the backing buffer when non-nil.
// Pooled buffers are for local scratch only. Use encodeManifest for network I/O.
func encodeManifestInto(m manifest, dst []byte) ([]byte, error) {
	if m.Format != manifestFormat {
		return nil, fmt.Errorf("unsupported manifest format %d", m.Format)
	}
	if m.Deleted {
		m.Journal = nil
		m.PrevSeg = nil
	}
	var stackMeta [maxJournalEntries]struct {
		offset uint32
		length uint32
	}
	var meta []struct {
		offset uint32
		length uint32
	}
	if len(m.Journal) > 0 {
		if len(m.Journal) <= len(stackMeta) {
			meta = stackMeta[:len(m.Journal)]
		} else {
			meta = make([]struct {
				offset uint32
				length uint32
			}, len(m.Journal))
		}
	}
	var trailerLen uint64
	for i := range m.Journal {
		e := &m.Journal[i]
		if !e.Inline {
			continue
		}
		rawLen := uint64(len(e.rawData))
		if rawLen == 0 {
			return nil, errors.New("inline journal entry missing payload bytes")
		}
		if rawLen > math.MaxUint32 || trailerLen > math.MaxUint32 || rawLen+4 > uint64(math.MaxUint32)-trailerLen {
			return nil, errors.New("inline manifest trailer overflow")
		}
		meta[i].offset = uint32(trailerLen)
		meta[i].length = uint32(rawLen)
		trailerLen += 4 + rawLen
	}
	estHeader := 512 + len(m.Journal)*512
	estTotal := uint64(estHeader)
	if trailerLen > 0 {
		estTotal += 1 + trailerLen
	}
	var out []byte
	if dst == nil {
		if estTotal > maxManifestWireBytes && trailerLen <= uint64(math.MaxInt) {
			out = make([]byte, 0, int(trailerLen)+estHeader)
		} else {
			out = make([]byte, 0, int(estTotal))
		}
	} else {
		out = dst[:0]
		if trailerLen <= uint64(math.MaxInt-estHeader) && cap(out) < int(estTotal) {
			out = slices.Grow(out, int(estTotal))
		}
	}
	out = append(out, `{"format":`...)
	out = strconv.AppendInt(out, int64(m.Format), 10)
	out = append(out, `,"transition_id":`...)
	out = appendJSONID(out, m.Transition)
	out = append(out, `,"generation":`...)
	out = appendJSONID(out, m.Generation)
	out = append(out, `,"owner":`...)
	out = appendJSONID(out, m.Owner)
	out = append(out, `,"epoch":`...)
	out = strconv.AppendUint(out, m.Epoch, 10)
	if m.Deleted {
		out = append(out, `,"deleted":true`...)
	} else {
		out = append(out, `,"deleted":false`...)
	}
	out = append(out, `,"snapshot":`...)
	out = appendJSONReference(out, m.Snapshot)
	out = append(out, `,"latest":`...)
	out = appendJSONReference(out, m.Latest)
	if m.PrevSeg != nil {
		out = append(out, `,"prev_seg":`...)
		out = appendJSONSegRef(out, *m.PrevSeg)
	}
	if len(m.Journal) > 0 {
		out = append(out, `,"journal":[`...)
		for i := range m.Journal {
			if i > 0 {
				out = append(out, ',')
			}
			e := m.Journal[i]
			if e.Inline {
				out = appendJSONJournalEntry(out, e, true, e.Compressed, meta[i].offset, meta[i].length)
			} else {
				out = appendJSONJournalEntry(out, e, false, false, 0, 0)
			}
		}
		out = append(out, ']')
	}
	if m.History != (historyRule{}) {
		out = appendJSONHistoryRule(append(out, `,"history":`...), m.History)
	}
	out = append(out, '}')
	if trailerLen == 0 {
		return out, nil
	}
	if trailerLen > uint64(math.MaxInt-len(out)-1) {
		return nil, errors.New("inline manifest trailer overflow")
	}
	out = slices.Grow(out, 1+int(trailerLen))
	out = append(out, '\n')
	var hdr [4]byte
	for i := range m.Journal {
		e := &m.Journal[i]
		if !e.Inline {
			continue
		}
		binary.BigEndian.PutUint32(hdr[:], meta[i].length)
		out = append(out, hdr[:]...)
		out = append(out, e.rawData...)
	}
	return out, nil
}

// decodeManifest parses a binary-framed manifest and verifies its canonical
// encoding and all inline payload digests. It rejects every other format,
// including v1, which had no format field: callers must never take a manifest
// they cannot read for a missing one.
func decodeManifest(body []byte) (manifest, error) {
	header, trailer, _ := bytes.Cut(body, []byte{'\n'})
	var m manifest
	if err := json.Unmarshal(header, &m); err != nil {
		return manifest{}, err
	}
	if m.Format != manifestFormat {
		return manifest{}, fmt.Errorf("unsupported manifest format %d", m.Format)
	}
	if len(body) > maxManifestWireBytes {
		return manifest{}, errors.New("oversized manifest")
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
		return manifest{}, errors.New("invalid manifest encoding")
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
			var prevHash string
			if prev.refHash != "" && prev.hashedRef == prev.Ref {
				prevHash = prev.refHash
			} else {
				prevJSON, err := json.Marshal(prev.Ref)
				if err != nil {
					return false
				}
				prevHash = digest(prevJSON)
			}
			if prevHash != e.Ref.ParentHash {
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

// payload returns the LTX bytes of an entry that a segment can pack, or nil if only its
// own file has them.
func (e journalEntry) payload() ([]byte, error) {
	if e.Inline {
		return decompressEntry(e.rawData, e.Compressed, e.Ref.Size)
	}
	return e.rawData, nil
}

// packedBytes is how much of the journal a segment would pack.
func packedBytes(journal []journalEntry) (n int64) {
	for _, e := range journal {
		if e.Inline || e.rawData != nil {
			n += e.Ref.Size
		}
	}
	return n
}

// encodeSegment packs the batches into one zstd frame: consecutive batches change the same
// pages, so together they are several times smaller than one by one.
func encodeSegment(idx segmentIndex, entries []journalEntry) ([]byte, error) {
	if len(entries) == 0 {
		return nil, errors.New("cannot seal empty segment")
	}
	if packedBytes(entries) > maxPackedBytes {
		return nil, errors.New("sealed segment exceeds size limit")
	}
	var packed []byte
	idx.Entries = make([]journalEntry, len(entries))
	for i, e := range entries {
		raw, err := e.payload()
		if err != nil {
			return nil, err
		}
		if e.Inline && len(raw) == 0 {
			return nil, fmt.Errorf("missing payload for inline batch %d", e.Ref.Batch)
		}
		if raw != nil && int64(len(raw)) != e.Ref.Size {
			return nil, fmt.Errorf("wrong payload size for batch %d", e.Ref.Batch)
		}
		packed = append(packed, raw...)
		idx.Entries[i] = journalEntry{Ref: e.Ref, Observed: e.Observed, Packed: raw != nil}
	}
	first, last := entries[0].Ref, entries[len(entries)-1].Ref
	idx.MinBatch, idx.MaxBatch = first.Batch, last.Batch
	idx.MinTXID, idx.MaxTXID = uint64(first.Head.Pos.TXID), uint64(last.Head.Pos.TXID)
	header, err := json.Marshal(idx)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, 8+len(header)+len(packed)/2)
	out = append(out, segmentMagic...)
	out = binary.BigEndian.AppendUint32(out, uint32(len(header)))
	out = append(out, header...)
	if len(packed) > 0 {
		out = segmentEnc.EncodeAll(packed, out)
	}
	if len(out) > maxSegmentBytes {
		return nil, errors.New("sealed segment exceeds size limit")
	}
	return out, nil
}

// decodeSegment checks a segment and its chain of descriptors. unpack checks the batches.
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
	if len(idx.Entries) == 0 || (idx.PrevSeg != nil && !idx.PrevSeg.valid()) ||
		slices.ContainsFunc(idx.Earlier, func(sr segRef) bool { return !sr.valid() }) {
		return decodedSegment{}, errors.New("invalid segment entries or references")
	}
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
	}
	if idx.MinBatch != idx.Entries[0].Ref.Batch || idx.MaxBatch != idx.Entries[len(idx.Entries)-1].Ref.Batch {
		return decodedSegment{}, errors.New("segment batch range mismatch")
	}
	return decodedSegment{Index: idx, frame: body[8+hlen:]}, nil
}

// unpack returns the packed batches by number, each checked against its descriptor.
func (d decodedSegment) unpack() (map[uint64][]byte, error) {
	var size int64
	for _, e := range d.Index.Entries {
		if e.Packed {
			size += e.Ref.Size
		}
	}
	if size > maxPackedBytes || size == 0 && len(d.frame) > 0 {
		return nil, errors.New("invalid packed segment size")
	}
	if size == 0 {
		return nil, nil
	}
	rest, err := decompressEntry(d.frame, true, size)
	if err != nil {
		return nil, fmt.Errorf("corrupt packed segment payload: %w", err)
	}
	batches := make(map[uint64][]byte, len(d.Index.Entries))
	for _, e := range d.Index.Entries {
		if !e.Packed {
			continue
		}
		raw := rest[:e.Ref.Size]
		rest = rest[e.Ref.Size:]
		if digest(raw) != e.Ref.DataHash {
			return nil, errors.New("corrupt packed segment payload")
		}
		batches[e.Ref.Batch] = raw
	}
	return batches, nil
}

func (p *Publisher) readSegment(ctx context.Context, k store.ActorKey, gen store.ID, sr segRef) (decodedSegment, error) {
	if telemetry.Purpose(ctx) == "other" {
		ctx = telemetry.WithPurpose(ctx, "restore")
	}
	body, _, err := p.data.Get(ctx, sr.key(k, gen))
	if err != nil {
		return decodedSegment{}, err
	}
	return sr.decode(body)
}

func (sr segRef) decode(body []byte) (decodedSegment, error) {
	if sr.Size != 0 && int64(len(body)) != sr.Size {
		return decodedSegment{}, errors.New("segment size mismatch")
	}
	return decodeSegment(body, sr.SHA256)
}

func sameSegRef(a, b *segRef) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func (s *session) sealOpenJournal(ctx context.Context, m manifest) (segRef, error) {
	s.segments = slices.DeleteFunc(s.segments, func(sr segRef) bool { return sr.MaxBatch <= m.Snapshot.Batch })
	start := time.Now()
	sr, err := s.sealEntries(ctx, m.Generation, m.Epoch, m.PrevSeg, s.segments, m.Journal)
	if err == nil {
		s.recordSealRTT(time.Since(start))
	}
	return sr, err
}

func (s *session) recordSealRTT(d time.Duration) {
	if s.sealRTT == 0 {
		s.sealRTT = d
	} else {
		s.sealRTT = (7*s.sealRTT + 3*d) / 10
	}
}

func (s *session) sealEntries(ctx context.Context, gen store.ID, epoch uint64, prevSeg *segRef, earlier []segRef, entries []journalEntry) (segRef, error) {
	idx := segmentIndex{PrevSeg: prevSeg, Earlier: earlier}
	data, err := encodeSegment(idx, entries)
	if err != nil {
		return segRef{}, err
	}
	last := entries[len(entries)-1].Ref
	sr := segRef{
		Operation: store.NewID(),
		Epoch:     epoch,
		EndTXID:   uint64(last.Head.Pos.TXID),
		MaxBatch:  last.Batch,
		SHA256:    digest(data),
		Size:      int64(len(data)),
	}
	sctx := telemetry.WithPurpose(ctx, "seal")
	if err := s.create(sctx, sr.key(s.key, gen), data); err != nil {
		return segRef{}, err
	}
	// Read back and verify the newly written segment before installing it in CAS.
	seg, err := s.p.readSegment(sctx, s.key, gen, sr)
	if err != nil {
		return segRef{}, err
	}
	if _, err := seg.unpack(); err != nil {
		return segRef{}, err
	}
	s.p.tel.JournalSealEntries.Observe(float64(len(entries)))
	return sr, nil
}

// manifestEncodedSize returns the exact encoded byte length of m using a
// pooled scratch buffer that never escapes this function.
func manifestEncodedSize(m manifest) (int, error) {
	bp := acquireManifestBuf()
	out, err := encodeManifestInto(m, *bp)
	if err != nil {
		releaseManifestBuf(bp, *bp)
		return 0, err
	}
	n := len(out)
	releaseManifestBuf(bp, out)
	return n, nil
}

// entryReader returns a streaming ReadCloser for a resolved journalEntry.
func (s *session) entryReader(f *fetcher, r reference, raw []byte) (io.ReadCloser, error) {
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
	body, err := f.open(r.key(s.key, s.m.Generation))
	if err != nil {
		return nil, err
	}
	return s.checked(body, r), nil
}
