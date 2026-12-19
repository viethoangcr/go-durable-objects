package ltxlog

import (
	"bytes"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/superfly/ltx"
)

func referenceEncode(t *testing.T, tr *Tracker, commit uint32, pages map[uint32][]byte, ts int64) []byte {
	t.Helper()
	var buf bytes.Buffer
	id := tr.pos.TXID + 1
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Cleanup()
	if err := enc.EncodeHeader(ltx.Header{
		Version: ltx.Version, PageSize: PageSize, Commit: commit,
		MinTXID: id, MaxTXID: id, PreApplyChecksum: tr.pos.PostApplyChecksum,
		Timestamp: ts,
	}); err != nil {
		t.Fatal(err)
	}
	for pgno := uint32(1); pgno <= commit; pgno++ {
		data, ok := pages[pgno]
		if !ok {
			continue
		}
		if err := tr.replace(pgno, data); err != nil {
			t.Fatal(err)
		}
		if err := enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tr.truncate(commit); err != nil {
		t.Fatal(err)
	}
	enc.SetPostApplyChecksum(tr.sum)
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	tr.pos = enc.PostApplyPos()
	return buf.Bytes()
}

func TestPooledEncoderMatchesUpstreamLTXByteForByte(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	randPage := func() []byte {
		b := make([]byte, PageSize)
		for i := range b {
			b[i] = byte(rng.Uint32())
		}
		return b
	}
	p1 := bytes.Repeat([]byte("sqlite-page-1---"), PageSize/16)
	p2 := randPage()
	p3 := bytes.Repeat([]byte{0xAA, 0x55}, PageSize/2)
	p2Updated := randPage()
	p1Shrink := bytes.Repeat([]byte("shrunk-page-1---"), PageSize/16)

	gotTr, err := Open("/nonexistent", ltx.Pos{})
	if err != nil {
		t.Fatal(err)
	}
	refTr, err := Open("/nonexistent", ltx.Pos{})
	if err != nil {
		t.Fatal(err)
	}

	steps := []struct {
		name   string
		commit uint32
		pages  map[uint32][]byte
		ts     int64
	}{
		{"snapshot_3_pages", 3, map[uint32][]byte{1: p1, 2: p2, 3: p3}, 1700000001000},
		{"incremental_1_page", 3, map[uint32][]byte{2: p2Updated}, 1700000002000},
		{"shrink_to_2_pages_with_dirtied_page_3", 2, map[uint32][]byte{1: p1Shrink, 3: p3}, 1700000003000},
	}

	var encoded [][]byte
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			var gotBuf bytes.Buffer
			if err := gotTr.encodeAt(&gotBuf, st.commit, st.pages, st.ts); err != nil {
				t.Fatalf("pooled encodeAt: %v", err)
			}
			want := referenceEncode(t, refTr, st.commit, st.pages, st.ts)
			if !bytes.Equal(gotBuf.Bytes(), want) {
				t.Fatalf("byte mismatch vs ltx.NewEncoder (got %d bytes, want %d bytes)", gotBuf.Len(), len(want))
			}
			if gotTr.Pos() != refTr.Pos() {
				t.Fatalf("Pos = %v, want %v", gotTr.Pos(), refTr.Pos())
			}
			encoded = append(encoded, bytes.Clone(gotBuf.Bytes()))
		})
	}

	// Verify Restore replays the full chain produced by pooledEncoder.
	dbPath := filepath.Join(t.TempDir(), "restored.db")
	if err := Restore(t.Context(), dbPath, gotTr.Pos(), source(encoded...)); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	data, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	wantDB := append(bytes.Clone(p1Shrink), p2Updated...)
	if !bytes.Equal(data, wantDB) {
		t.Fatalf("restored DB mismatch: len=%d want=%d", len(data), len(wantDB))
	}

	// Verify upstream ltx.NewCompactor accepts the pooled files.
	readers := make([]io.Reader, len(encoded))
	for i, b := range encoded {
		readers[i] = bytes.NewReader(b)
	}
	var compacted bytes.Buffer
	comp, err := ltx.NewCompactor(&compacted, readers)
	if err != nil {
		t.Fatalf("NewCompactor: %v", err)
	}
	if err := comp.Compact(t.Context()); err != nil {
		t.Fatalf("Compact: %v", err)
	}
}

func TestPooledEncoderConcurrentRace(t *testing.T) {
	p1 := bytes.Repeat([]byte("concurrent-test!"), PageSize/16)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tr, err := Open("/nonexistent", ltx.Pos{})
			if err != nil {
				t.Error(err)
				return
			}
			var buf bytes.Buffer
			for range 20 {
				buf.Reset()
				if err := tr.Encode(&buf, 1, map[uint32][]byte{1: p1}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func BenchmarkTrackerEncode(b *testing.B) {
	tr, err := Open("/nonexistent", ltx.Pos{})
	if err != nil {
		b.Fatal(err)
	}
	p1 := bytes.Repeat([]byte("abcd1234"), PageSize/8)
	p2 := make([]byte, PageSize)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range p2 {
		p2[i] = byte(rng.Uint32())
	}
	var buf bytes.Buffer
	if err := tr.Encode(&buf, 2, map[uint32][]byte{1: p1, 2: p2}); err != nil {
		b.Fatal(err)
	}
	pages := map[uint32][]byte{2: p2}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		buf.Reset()
		if err := tr.Encode(&buf, 2, pages); err != nil {
			b.Fatal(err)
		}
	}
}
