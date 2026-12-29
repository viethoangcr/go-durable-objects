package ltxlog

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"slices"

	"github.com/superfly/ltx"
)

type compactScratch struct {
	merged    map[uint32][]byte
	backing   []byte
	remaining int
	streaming bool
}

func (s *compactScratch) add(pgno uint32, page []byte, files int) {
	if s.streaming {
		return
	}
	if dst, ok := s.merged[pgno]; ok {
		copy(dst, page)
		return
	}
	if len(s.backing)+PageSize > cap(s.backing) {
		if s.remaining == 0 {
			s.streaming = true
			s.merged = nil
			s.backing = nil
			return
		}
		allocPages := min(s.remaining, max(4, files))
		s.remaining -= allocPages
		s.backing = make([]byte, 0, allocPages*PageSize)
	}
	start := len(s.backing)
	s.backing = s.backing[:start+PageSize]
	copy(s.backing[start:], page)
	s.merged[pgno] = s.backing[start : start+PageSize]
}

func (s *compactScratch) shrink(commit uint32) {
	if s.streaming {
		return
	}
	for pgno := range s.merged {
		if pgno > commit {
			delete(s.merged, pgno)
		}
	}
}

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

	// Bound decompressed scratch across all chunks, including pages removed
	// by a shrink. Once exceeded, continue validating every remaining page and
	// file in O(1) memory before delegating to the streaming compactor so no
	// output is written and ltx v0.5.3 never sees an unchecked header or block.
	scratch := compactScratch{
		merged:    make(map[uint32][]byte),
		remaining: (256 << 10) / PageSize,
	}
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
		if err := checkHeader(hdr); err != nil {
			return err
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
			if err := checkPageBlock(br); err != nil {
				return err
			}
			var ph ltx.PageHeader
			if err := dec.DecodePage(&ph, page); err == io.EOF {
				break
			} else if err != nil {
				return err
			}
			if err := checkPageOrder(hdr, prev, ph.Pgno); err != nil {
				return err
			}
			scratch.add(ph.Pgno, page, len(files))
			prev = ph.Pgno
		}
		if hdr.IsSnapshot() && prev != hdr.Commit {
			return errors.New("incomplete LTX snapshot")
		}
		if err := dec.Close(); err != nil {
			return err
		}
		if i > 0 && hdr.Commit < lastCommit {
			scratch.shrink(hdr.Commit)
		}
		lastCommit = hdr.Commit
		curPos = dec.PostApplyPos()
	}
	if scratch.streaming {
		return compactStreaming(ctx, w, files)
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
	for pgno := range scratch.merged {
		enc.pgnos = append(enc.pgnos, pgno)
	}
	slices.Sort(enc.pgnos)
	for _, pgno := range enc.pgnos {
		if err := enc.encodePage(pgno, scratch.merged[pgno]); err != nil {
			return err
		}
	}
	_, err := enc.close(curPos.PostApplyChecksum)
	return err
}

func compactStreaming(ctx context.Context, w io.Writer, files [][]byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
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
