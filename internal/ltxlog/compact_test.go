package ltxlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"
)

func TestCompactMatchesUpstreamLTXByteForByte(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 13))
	randPage := func() []byte {
		b := make([]byte, PageSize)
		for i := range b {
			b[i] = byte(rng.Uint32())
		}
		return b
	}
	encode := func(t *testing.T, tr *Tracker, commit uint32, pages map[uint32][]byte, ts int64) []byte {
		t.Helper()
		var buf bytes.Buffer
		if err := tr.encodeAt(&buf, commit, pages, ts); err != nil {
			t.Fatalf("encodeAt: %v", err)
		}
		return bytes.Clone(buf.Bytes())
	}

	p1 := bytes.Repeat([]byte("alpha-page-1----"), PageSize/16)
	p2 := randPage()
	p3 := bytes.Repeat([]byte{0x11, 0x22}, PageSize/2)
	p4 := randPage()
	p2b := randPage()
	p2c := bytes.Repeat([]byte("beta-page-2-----"), PageSize/16)
	p1b := bytes.Repeat([]byte("gamma-page-1----"), PageSize/16)

	compare := func(t *testing.T, files [][]byte) {
		t.Helper()
		var got bytes.Buffer
		if err := Compact(t.Context(), &got, files); err != nil {
			t.Fatalf("Compact: %v", err)
		}
		readers := make([]io.Reader, len(files))
		for i, f := range files {
			readers[i] = bytes.NewReader(f)
		}
		var want bytes.Buffer
		comp, err := ltx.NewCompactor(&want, readers)
		if err != nil {
			t.Fatalf("ltx.NewCompactor: %v", err)
		}
		if err := comp.Compact(t.Context()); err != nil {
			t.Fatalf("comp.Compact: %v", err)
		}
		if !bytes.Equal(got.Bytes(), want.Bytes()) {
			t.Fatalf("compacted output mismatch: got %d bytes, want %d bytes", got.Len(), want.Len())
		}
	}

	t.Run("two_file_incremental", func(t *testing.T) {
		tr, _ := Open("/nonexistent", ltx.Pos{})
		f1 := encode(t, tr, 3, map[uint32][]byte{1: p1, 2: p2, 3: p3}, 1700000001000)
		f2 := encode(t, tr, 3, map[uint32][]byte{2: p2b}, 1700000002000)
		f3 := encode(t, tr, 3, map[uint32][]byte{1: p1b}, 1700000003000)
		_ = f1
		compare(t, [][]byte{f2, f3})
	})

	t.Run("five_file_overlapping_overwrites", func(t *testing.T) {
		tr, _ := Open("/nonexistent", ltx.Pos{})
		_ = encode(t, tr, 3, map[uint32][]byte{1: p1, 2: p2, 3: p3}, 1700000001000)
		f2 := encode(t, tr, 3, map[uint32][]byte{2: p2b}, 1700000002000)
		f3 := encode(t, tr, 3, map[uint32][]byte{1: p1b, 2: p2c}, 1700000003000)
		f4 := encode(t, tr, 4, map[uint32][]byte{4: p4}, 1700000004000)
		f5 := encode(t, tr, 4, map[uint32][]byte{2: p2, 3: p3}, 1700000005000)
		f6 := encode(t, tr, 4, map[uint32][]byte{1: p1, 4: p4}, 1700000006000)
		compare(t, [][]byte{f2, f3, f4, f5, f6})
	})

	t.Run("snapshot_plus_deltas", func(t *testing.T) {
		tr, _ := Open("/nonexistent", ltx.Pos{})
		snap := encode(t, tr, 3, map[uint32][]byte{1: p1, 2: p2, 3: p3}, 1700000001000)
		d1 := encode(t, tr, 3, map[uint32][]byte{2: p2b}, 1700000002000)
		d2 := encode(t, tr, 4, map[uint32][]byte{1: p1b, 4: p4}, 1700000003000)
		compare(t, [][]byte{snap, d1, d2})
	})

	t.Run("large_compressible_batch", func(t *testing.T) {
		tr, _ := Open("/nonexistent", ltx.Pos{})
		pages := make(map[uint32][]byte)
		for i := uint32(1); i <= 512; i++ {
			pages[i] = p3
		}
		snap := encode(t, tr, 512, pages, 1700000001000)
		delta := encode(t, tr, 512, map[uint32][]byte{1: p1b}, 1700000002000)
		compare(t, [][]byte{snap, delta})
	})

	t.Run("shrink_drops_page_beyond_final_commit", func(t *testing.T) {
		tr, _ := Open("/nonexistent", ltx.Pos{})
		_ = encode(t, tr, 4, map[uint32][]byte{1: p1, 2: p2, 3: p3, 4: p4}, 1700000001000)
		d1 := encode(t, tr, 4, map[uint32][]byte{3: p3, 4: p2b}, 1700000002000)
		d2 := encode(t, tr, 2, map[uint32][]byte{1: p1b}, 1700000003000)
		compare(t, [][]byte{d1, d2})
	})
}

func TestCompactStreamingValidatesAllInputs(t *testing.T) {
	page := bytes.Repeat([]byte{0x3c}, PageSize)
	tr, err := Open("/nonexistent", ltx.Pos{})
	if err != nil {
		t.Fatal(err)
	}
	pages := make(map[uint32][]byte, 65)
	for i := uint32(1); i <= 65; i++ {
		pages[i] = page
	}
	var snapBuf bytes.Buffer
	if err := tr.encodeAt(&snapBuf, 65, pages, 1700000001000); err != nil {
		t.Fatal(err)
	}
	snap := bytes.Clone(snapBuf.Bytes())
	snapPos := tr.Pos()

	deltaPage := bytes.Repeat([]byte{0x5a}, PageSize)
	var deltaBuf bytes.Buffer
	if err := tr.encodeAt(&deltaBuf, 65, map[uint32][]byte{1: deltaPage}, 1700000002000); err != nil {
		t.Fatal(err)
	}
	delta := bytes.Clone(deltaBuf.Bytes())
	deltaPos := tr.Pos()

	encodeCustom := func(t *testing.T, h ltx.Header, pgno uint32, p []byte, sum ltx.Checksum) []byte {
		t.Helper()
		var buf bytes.Buffer
		enc, err := ltx.NewEncoder(&buf)
		if err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodeHeader(h); err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, p); err != nil {
			t.Fatal(err)
		}
		enc.SetPostApplyChecksum(sum)
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}

	t.Run("oversize_page_block_in_second_file", func(t *testing.T) {
		bad := bytes.Clone(delta)
		binary.BigEndian.PutUint32(bad[ltx.HeaderSize+ltx.PageHeaderSize:], uint32(lz4.CompressBlockBound(PageSize))+1)
		var out bytes.Buffer
		err := Compact(t.Context(), &out, [][]byte{snap, bad})
		if err == nil || !strings.Contains(err.Error(), "invalid LTX v3 page block") {
			t.Fatalf("got err=%v, want invalid LTX v3 page block", err)
		}
		if out.Len() != 0 {
			t.Fatalf("wrote %d bytes on error", out.Len())
		}
	})

	t.Run("pre_apply_checksum_mismatch_in_second_file", func(t *testing.T) {
		bad := encodeCustom(t, ltx.Header{
			Version:          ltx.Version,
			PageSize:         PageSize,
			Commit:           65,
			MinTXID:          2,
			MaxTXID:          2,
			PreApplyChecksum: snapPos.PostApplyChecksum ^ 1,
		}, 1, deltaPage, deltaPos.PostApplyChecksum)
		var out bytes.Buffer
		err := Compact(t.Context(), &out, [][]byte{snap, bad})
		var mismatch *ltx.PosMismatchError
		if !errors.As(err, &mismatch) {
			t.Fatalf("got err=%v, want PosMismatchError", err)
		}
		if out.Len() != 0 {
			t.Fatalf("wrote %d bytes on error", out.Len())
		}
	})

	t.Run("incomplete_snapshot_over_64_pages", func(t *testing.T) {
		var buf bytes.Buffer
		enc, err := ltx.NewEncoder(&buf)
		if err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodeHeader(ltx.Header{
			Version:  ltx.Version,
			PageSize: PageSize,
			Commit:   66,
			MinTXID:  1,
			MaxTXID:  1,
		}); err != nil {
			t.Fatal(err)
		}
		var sum ltx.Checksum = ltx.ChecksumFlag
		for i := uint32(1); i <= 65; i++ {
			if err := enc.EncodePage(ltx.PageHeader{Pgno: i}, page); err != nil {
				t.Fatal(err)
			}
			sum = ltx.ChecksumFlag | (sum ^ ltx.ChecksumPage(i, page))
		}
		enc.SetPostApplyChecksum(sum)
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		err = Compact(t.Context(), &out, [][]byte{buf.Bytes()})
		if err == nil || !strings.Contains(err.Error(), "incomplete LTX snapshot") {
			t.Fatalf("got err=%v, want incomplete LTX snapshot", err)
		}
		if out.Len() != 0 {
			t.Fatalf("wrote %d bytes on error", out.Len())
		}
	})

	t.Run("page_beyond_commit_in_second_file", func(t *testing.T) {
		bad := bytes.Clone(delta)
		binary.BigEndian.PutUint32(bad[ltx.HeaderSize:], 66)
		var out bytes.Buffer
		err := Compact(t.Context(), &out, [][]byte{snap, bad})
		if err == nil || !strings.Contains(err.Error(), "invalid LTX page order or number: 66") {
			t.Fatalf("got err=%v, want invalid LTX page order", err)
		}
		if out.Len() != 0 {
			t.Fatalf("wrote %d bytes on error", out.Len())
		}
	})

	t.Run("oversize_page_block_at_page_66_in_same_file", func(t *testing.T) {
		tr2, err := Open("/nonexistent", ltx.Pos{})
		if err != nil {
			t.Fatal(err)
		}
		pages66 := make(map[uint32][]byte, 66)
		for i := uint32(1); i <= 66; i++ {
			pages66[i] = page
		}
		var buf bytes.Buffer
		if err := tr2.encodeAt(&buf, 66, pages66, 1700000001000); err != nil {
			t.Fatal(err)
		}
		raw := bytes.Clone(buf.Bytes())
		// Locate page 66's block size prefix (header + 65 valid page blocks).
		off := ltx.HeaderSize
		for range 65 {
			sz := binary.BigEndian.Uint32(raw[off+ltx.PageHeaderSize:])
			off += ltx.PageHeaderSize + 4 + int(sz)
		}
		if pgno := binary.BigEndian.Uint32(raw[off:]); pgno != 66 {
			t.Fatalf("expected pgno 66 at offset %d, got %d", off, pgno)
		}
		binary.BigEndian.PutUint32(raw[off+ltx.PageHeaderSize:], ^uint32(0))
		var out bytes.Buffer
		err = Compact(t.Context(), &out, [][]byte{raw})
		if err == nil || !strings.Contains(err.Error(), "invalid LTX v3 page block") {
			t.Fatalf("got err=%v, want invalid LTX v3 page block", err)
		}
		if out.Len() != 0 {
			t.Fatalf("wrote %d bytes on error", out.Len())
		}
	})

	t.Run("no_checksum_header_in_second_file", func(t *testing.T) {
		bad := encodeCustom(t, ltx.Header{
			Version:  ltx.Version,
			Flags:    ltx.HeaderFlagNoChecksum,
			PageSize: PageSize,
			Commit:   65,
			MinTXID:  2,
			MaxTXID:  2,
		}, 1, deltaPage, 0)
		var out bytes.Buffer
		err := Compact(t.Context(), &out, [][]byte{snap, bad})
		if err == nil || !strings.Contains(err.Error(), "unsupported LTX page size") {
			t.Fatalf("got err=%v, want unsupported LTX header", err)
		}
		if out.Len() != 0 {
			t.Fatalf("wrote %d bytes on error", out.Len())
		}
	})
}
