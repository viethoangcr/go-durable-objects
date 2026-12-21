package ltxlog

import (
	"bytes"
	"io"
	"math/rand/v2"
	"testing"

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
