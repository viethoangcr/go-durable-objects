package ltxlog

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"
)

// Compact merges one or more contiguous LTX v3 transaction buffers into a
// single LTX v3 file written to w, reusing pooled buffers and encoder state.
func Compact(ctx context.Context, w io.Writer, files [][]byte) error {
	if len(files) == 0 {
		return errors.New("compact requires at least one LTX file")
	}
	br := bufioReaderPool.Get().(*bufio.Reader)
	defer func() {
		br.Reset(nil)
		bufioReaderPool.Put(br)
	}()
	pagePtr := pageBufPool.Get().(*[PageSize]byte)
	defer pageBufPool.Put(pagePtr)
	page := pagePtr[:]

	merged := make(map[uint32][]byte)
	// Bound decompressed scratch across all chunks, including pages removed
	// by a shrink. No output is written until the entire merge is ready.
	remaining := (256 << 10) / PageSize
	var backing []byte
	var firstHdr, lastHdr ltx.Header
	var curPos ltx.Pos
	var lastCommit uint32

	for i, raw := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		br.Reset(bytes.NewReader(raw))
		dec := ltx.NewDecoder(br)
		dec.SetRetainPageIndex(false)
		if err := dec.DecodeHeader(); err != nil {
			return err
		}
		hdr := dec.Header()
		if hdr.PageSize != PageSize || hdr.Commit == 0 || hdr.Commit > MaxPages || hdr.NoChecksum() {
			return errors.New("unsupported LTX page size, database size or checksum mode")
		}
		if i == 0 {
			firstHdr = hdr
		} else if hdr.PreApplyPos() != curPos {
			return ltx.NewPosMismatchError(curPos)
		}
		lastHdr = hdr

		var prev uint32
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			prefix, err := br.Peek(ltx.PageHeaderSize + 4)
			if err != nil {
				return err
			}
			if binary.BigEndian.Uint32(prefix) != 0 {
				flags := binary.BigEndian.Uint16(prefix[4:])
				size := binary.BigEndian.Uint32(prefix[6:])
				if flags != ltx.PageHeaderFlagSize || size == 0 || size > uint32(lz4.CompressBlockBound(PageSize)) {
					return errors.New("invalid LTX v3 page block")
				}
			}
			var ph ltx.PageHeader
			if err := dec.DecodePage(&ph, page); err == io.EOF {
				break
			} else if err != nil {
				return err
			}
			if ph.Pgno <= prev || ph.Pgno > hdr.Commit || (hdr.IsSnapshot() && ph.Pgno != prev+1) {
				return fmt.Errorf("invalid LTX page order or number: %d", ph.Pgno)
			}
			if dst, ok := merged[ph.Pgno]; ok {
				copy(dst, page)
			} else {
				if len(backing)+PageSize > cap(backing) {
					if remaining == 0 {
						return compactStreaming(ctx, w, files)
					}
					allocPages := min(remaining, max(4, len(files)))
					remaining -= allocPages
					backing = make([]byte, 0, allocPages*PageSize)
				}
				start := len(backing)
				backing = backing[:start+PageSize]
				copy(backing[start:], page)
				merged[ph.Pgno] = backing[start : start+PageSize]
			}
			prev = ph.Pgno
		}
		if hdr.IsSnapshot() && prev != hdr.Commit {
			return errors.New("incomplete LTX snapshot")
		}
		if err := dec.Close(); err != nil {
			return err
		}
		if i > 0 && hdr.Commit < lastCommit {
			for pgno := range merged {
				if pgno > hdr.Commit {
					delete(merged, pgno)
				}
			}
		}
		lastCommit = hdr.Commit
		curPos = dec.PostApplyPos()
	}

	enc := acquireEncoder(w)
	defer releaseEncoder(enc)
	if err := enc.encodeHeader(ltx.Header{
		Version:          ltx.Version,
		PageSize:         PageSize,
		Commit:           lastCommit,
		MinTXID:          firstHdr.MinTXID,
		MaxTXID:          lastHdr.MaxTXID,
		PreApplyChecksum: firstHdr.PreApplyChecksum,
		Timestamp:        lastHdr.Timestamp,
	}); err != nil {
		return err
	}
	for pgno := range merged {
		enc.pgnos = append(enc.pgnos, pgno)
	}
	slices.Sort(enc.pgnos)
	for _, pgno := range enc.pgnos {
		if err := enc.encodePage(pgno, merged[pgno]); err != nil {
			return err
		}
	}
	_, err := enc.close(curPos.PostApplyChecksum)
	return err
}

func compactStreaming(ctx context.Context, w io.Writer, files [][]byte) error {
	readers := make([]io.Reader, len(files))
	for i, data := range files {
		readers[i] = bytes.NewReader(data)
	}
	compactor, err := ltx.NewCompactor(w, readers)
	if err != nil {
		return err
	}
	return compactor.Compact(ctx)
}
