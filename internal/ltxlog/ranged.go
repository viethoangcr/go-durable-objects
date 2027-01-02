package ltxlog

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/internal/diskbudget"
)

const chunkStreamBufSize = 32 << 10

// SnapshotChunk describes one page-aligned byte range inside a standard LTX v3 snapshot.
type SnapshotChunk struct {
	Offset int64  `json:"off"`
	Length int64  `json:"len"`
	SHA256 string `json:"sha256,omitempty"`
}

type chunkPage struct {
	pgno uint32
	sum  ltx.Checksum
}

type chunkResult struct {
	partial ltx.Checksum
	pages   []chunkPage
}

// IndexSnapshotChunks scans an LTX v3 snapshot and partitions its page stream
// into page-aligned, SHA-256-authenticated byte ranges of roughly targetChunkBytes
// (at most 8 chunks).
func IndexSnapshotChunks(r io.ReaderAt, size, targetChunkBytes int64) ([]SnapshotChunk, error) {
	if size <= ltx.HeaderSize+ltx.TrailerSize || targetChunkBytes <= 0 {
		return nil, errors.New("invalid snapshot size or chunk target")
	}
	var hdrBuf [ltx.HeaderSize]byte
	if _, err := r.ReadAt(hdrBuf[:], 0); err != nil {
		return nil, err
	}
	var hdr ltx.Header
	if err := hdr.UnmarshalBinary(hdrBuf[:]); err != nil {
		return nil, err
	}
	if err := checkHeader(hdr); err != nil {
		return nil, err
	}
	if !hdr.IsSnapshot() {
		return nil, errors.New("chunk indexing requires a snapshot LTX file")
	}
	// Cap chunks at 8 to bound per-restore HTTP range connections.
	if target := (size + 7) / 8; target > targetChunkBytes {
		targetChunkBytes = target
	}
	copyBuf := make([]byte, chunkStreamBufSize)
	var chunks []SnapshotChunk
	var curStart int64
	var curPages int
	off := int64(ltx.HeaderSize)
	endLimit := size - ltx.TrailerSize
	var phBuf [ltx.PageHeaderSize]byte
	var sizeBuf [4]byte
	appendChunk := func(start, length int64) error {
		sum, err := hashSection(r, start, length, copyBuf)
		if err != nil {
			return err
		}
		chunks = append(chunks, SnapshotChunk{Offset: start, Length: length, SHA256: sum})
		return nil
	}
	for {
		if off+ltx.PageHeaderSize > endLimit {
			return nil, errors.New("truncated snapshot page header")
		}
		if _, err := r.ReadAt(phBuf[:], off); err != nil {
			return nil, err
		}
		var ph ltx.PageHeader
		if err := ph.UnmarshalBinary(phBuf[:]); err != nil {
			return nil, err
		}
		if ph.IsZero() {
			if curPages > 0 {
				if err := appendChunk(curStart, off-curStart); err != nil {
					return nil, err
				}
			}
			break
		}
		if ph.Flags&ltx.PageHeaderFlagSize == 0 {
			return nil, errors.New("expected sized LTX page frame")
		}
		if off+ltx.PageHeaderSize+4 > endLimit {
			return nil, errors.New("truncated snapshot page size")
		}
		if _, err := r.ReadAt(sizeBuf[:], off+ltx.PageHeaderSize); err != nil {
			return nil, err
		}
		compLen := int64(binary.BigEndian.Uint32(sizeBuf[:]))
		nextOff := off + ltx.PageHeaderSize + 4 + compLen
		if nextOff > endLimit {
			return nil, errors.New("truncated snapshot page payload")
		}
		if curPages == 0 {
			curStart = off
		}
		curPages++
		off = nextOff
		if off-curStart >= targetChunkBytes && len(chunks) < 7 {
			if err := appendChunk(curStart, off-curStart); err != nil {
				return nil, err
			}
			curPages = 0
		}
	}
	return chunks, nil
}

func hashSection(r io.ReaderAt, off, length int64, buf []byte) (string, error) {
	h := sha256.New()
	if _, err := io.CopyBuffer(h, io.NewSectionReader(r, off, length), buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func validateChunkBounds(chunks []SnapshotChunk, totalSize int64) error {
	if len(chunks) == 0 {
		return errors.New("no snapshot chunks")
	}
	prevEnd := int64(ltx.HeaderSize)
	endLimit := totalSize - ltx.TrailerSize
	for i, ch := range chunks {
		if ch.Offset < prevEnd || ch.Length <= 0 || ch.Offset > endLimit-ch.Length {
			return fmt.Errorf("invalid or overlapping snapshot chunk %d", i)
		}
		if len(ch.SHA256) != 64 {
			return fmt.Errorf("missing SHA-256 digest for snapshot chunk %d", i)
		}
		prevEnd = ch.Offset + ch.Length
	}
	return nil
}

// RestoreParallelSnapshot streams, authenticates, and decodes page-aligned snapshot
// ranges concurrently with O(1) memory per chunk, verifies strict disjointness,
// exact page coverage, per-chunk SHA-256, and the commutative XOR PostApplyChecksum,
// and links the result to path. On success it returns a populated Tracker ready for
// ApplyMore on tail batches.
func RestoreParallelSnapshot(
	ctx context.Context,
	path string,
	expected ltx.Pos,
	totalSize int64,
	chunks []SnapshotChunk,
	openRange func(ctx context.Context, offset, length int64) (io.ReadCloser, error),
) (*Tracker, error) {
	if expected.TXID == 0 || totalSize <= ltx.HeaderSize+ltx.TrailerSize {
		return nil, errors.New("invalid parallel snapshot restore parameters")
	}
	if err := validateChunkBounds(chunks, totalSize); err != nil {
		return nil, err
	}
	hdr, trailer, err := readSnapshotMeta(ctx, totalSize, openRange)
	if err != nil {
		return nil, err
	}
	if err := checkHeader(hdr); err != nil {
		return nil, err
	}
	if !hdr.IsSnapshot() || hdr.MaxTXID != expected.TXID || trailer.PostApplyChecksum != expected.PostApplyChecksum {
		return nil, ltx.ErrChecksumMismatch
	}
	if err := diskbudget.Reserve(ctx, int64(hdr.Commit)*PageSize); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".restore-par-*")
	if err != nil {
		return nil, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err := f.Truncate(int64(hdr.Commit) * PageSize); err != nil {
		return nil, err
	}

	lockPgno := ltx.LockPgno(PageSize)
	results := make([]chunkResult, len(chunks))
	errs := make([]error, len(chunks))

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	for i, ch := range chunks {
		wg.Go(func() {
			if results[i], errs[i] = decodeSnapshotChunk(ctx, f, ch, hdr.Commit, lockPgno, openRange); errs[i] != nil {
				cancel() // the other parts are of no use
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	pages, err := mergeChunkResults(hdr.Commit, lockPgno, results, trailer.PostApplyChecksum)
	if err != nil {
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	if err := os.Link(f.Name(), path); err != nil {
		return nil, err
	}
	return &Tracker{pos: expected, pages: pages, sum: trailer.PostApplyChecksum}, nil
}

func mergeChunkResults(commit, lockPgno uint32, results []chunkResult, expected ltx.Checksum) ([]ltx.Checksum, error) {
	pages := make([]ltx.Checksum, commit)
	seen := make([]bool, commit)
	var combined ltx.Checksum
	for _, res := range results {
		for _, cp := range res.pages {
			idx := cp.pgno - 1
			if seen[idx] {
				return nil, fmt.Errorf("duplicate snapshot page %d", cp.pgno)
			}
			seen[idx] = true
			pages[idx] = cp.sum
		}
		combined ^= res.partial
	}
	for i := range commit {
		pgno := uint32(i + 1)
		if pgno == lockPgno {
			continue
		}
		if !seen[i] {
			return nil, fmt.Errorf("missing snapshot page %d", pgno)
		}
	}
	if ltx.ChecksumFlag|combined != expected {
		return nil, ltx.ErrChecksumMismatch
	}
	return pages, nil
}

func readSnapshotMeta(ctx context.Context, totalSize int64, openRange func(context.Context, int64, int64) (io.ReadCloser, error)) (ltx.Header, ltx.Trailer, error) {
	var hdr ltx.Header
	var trailer ltx.Trailer
	var hdrBuf [ltx.HeaderSize]byte
	var trBuf [ltx.TrailerSize]byte
	var errHdr, errTr error
	var wg sync.WaitGroup
	wg.Go(func() {
		rc, err := openRange(ctx, 0, ltx.HeaderSize)
		if err != nil {
			errHdr = err
			return
		}
		defer rc.Close()
		if _, err := io.ReadFull(rc, hdrBuf[:]); err != nil {
			errHdr = err
			return
		}
		errHdr = hdr.UnmarshalBinary(hdrBuf[:])
	})
	wg.Go(func() {
		rc, err := openRange(ctx, totalSize-ltx.TrailerSize, ltx.TrailerSize)
		if err != nil {
			errTr = err
			return
		}
		defer rc.Close()
		if _, err := io.ReadFull(rc, trBuf[:]); err != nil {
			errTr = err
			return
		}
		errTr = trailer.UnmarshalBinary(trBuf[:])
	})
	wg.Wait()
	return hdr, trailer, errors.Join(errHdr, errTr)
}

func decodeSnapshotChunk(
	ctx context.Context,
	out *os.File,
	ch SnapshotChunk,
	commit, lockPgno uint32,
	openRange func(context.Context, int64, int64) (io.ReadCloser, error),
) (chunkResult, error) {
	rc, err := openRange(ctx, ch.Offset, ch.Length)
	if err != nil {
		return chunkResult{}, err
	}
	defer rc.Close()

	h := sha256.New()
	br := bufio.NewReaderSize(io.TeeReader(io.LimitReader(rc, ch.Length), h), chunkStreamBufSize)
	compBuf := make([]byte, lz4.CompressBlockBound(PageSize))
	pagePtr := pageBufPool.Get().(*[PageSize]byte)
	defer pageBufPool.Put(pagePtr)
	page := pagePtr[:]

	var (
		phBuf    [ltx.PageHeaderSize]byte
		sizeBuf  [4]byte
		res      chunkResult
		prevPgno uint32
		consumed int64
	)
	for consumed < ch.Length {
		if err := ctx.Err(); err != nil {
			return chunkResult{}, err
		}
		if ch.Length-consumed < ltx.PageHeaderSize+4 {
			return chunkResult{}, errors.New("truncated chunk page frame")
		}
		if _, err := io.ReadFull(br, phBuf[:]); err != nil {
			return chunkResult{}, err
		}
		var ph ltx.PageHeader
		if err := ph.UnmarshalBinary(phBuf[:]); err != nil {
			return chunkResult{}, err
		}
		if ph.Pgno == 0 || ph.Pgno > commit || ph.Pgno == lockPgno || ph.Pgno <= prevPgno || ph.Flags&ltx.PageHeaderFlagSize == 0 {
			return chunkResult{}, errors.New("invalid or out-of-order chunk page header")
		}
		if _, err := io.ReadFull(br, sizeBuf[:]); err != nil {
			return chunkResult{}, err
		}
		compLen := int(binary.BigEndian.Uint32(sizeBuf[:]))
		frameLen := int64(ltx.PageHeaderSize + 4 + compLen)
		if compLen <= 0 || compLen > len(compBuf) || frameLen > ch.Length-consumed {
			return chunkResult{}, errors.New("invalid compressed chunk page length")
		}
		if _, err := io.ReadFull(br, compBuf[:compLen]); err != nil {
			return chunkResult{}, err
		}
		dn, err := lz4.UncompressBlock(compBuf[:compLen], page)
		if err != nil || dn != PageSize {
			return chunkResult{}, fmt.Errorf("lz4 decode pgno %d: %w", ph.Pgno, err)
		}
		if _, err := out.WriteAt(page, int64(ph.Pgno-1)*PageSize); err != nil {
			return chunkResult{}, err
		}
		sum := ltx.ChecksumPage(ph.Pgno, page)
		res.pages = append(res.pages, chunkPage{pgno: ph.Pgno, sum: sum})
		res.partial ^= sum
		prevPgno = ph.Pgno
		consumed += frameLen
	}
	if hex.EncodeToString(h.Sum(nil)) != ch.SHA256 {
		return chunkResult{}, ltx.ErrChecksumMismatch
	}
	return res, nil
}
