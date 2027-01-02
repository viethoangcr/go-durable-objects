package ltxlog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/superfly/ltx"
)

func buildTestSnapshot(t *testing.T, nPages int) ([]byte, ltx.Pos) {
	t.Helper()
	var tr Tracker
	tr.sum = ltx.ChecksumFlag
	pages := make(map[uint32][]byte, nPages)
	for i := range nPages {
		pg := make([]byte, PageSize)
		for j := range pg {
			pg[j] = byte((i*31 + j*7) & 0xff)
		}
		pages[uint32(i+1)] = pg
	}
	var initBuf bytes.Buffer
	if err := tr.Encode(&initBuf, uint32(nPages), pages); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db.sqlite")
	used := false
	if err := tr.Restore(t.Context(), dbPath, tr.Pos(), func() (io.ReadCloser, error) {
		if used {
			return nil, io.EOF
		}
		used = true
		return io.NopCloser(bytes.NewReader(initBuf.Bytes())), nil
	}); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var snap bytes.Buffer
	if err := tr.Snapshot(t.Context(), &snap, f, time.Now()); err != nil {
		t.Fatal(err)
	}
	return snap.Bytes(), tr.Pos()
}

// One failed part stops the others, which would only be thrown away.
func TestParallelSnapshotStopsAtFirstError(t *testing.T) {
	snap, pos := buildTestSnapshot(t, 256)
	chunks, err := IndexSnapshotChunks(bytes.NewReader(snap), int64(len(snap)), int64(len(snap))/4)
	if err != nil {
		t.Fatal(err)
	}
	refused := errors.New("refused")
	_, err = RestoreParallelSnapshot(t.Context(), filepath.Join(t.TempDir(), "db"), pos, int64(len(snap)), chunks, func(ctx context.Context, off, length int64) (io.ReadCloser, error) {
		switch {
		case off == chunks[0].Offset:
			return nil, refused
		case off > chunks[0].Offset && off < int64(len(snap))-ltx.TrailerSize:
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return io.NopCloser(bytes.NewReader(snap[off : off+length])), nil
	})
	if !errors.Is(err, refused) {
		t.Fatal(err)
	}
}

func TestIndexAndRestoreParallelSnapshot(t *testing.T) {
	snap, pos := buildTestSnapshot(t, 256) // 1 MiB uncompressed
	chunks, err := IndexSnapshotChunks(bytes.NewReader(snap), int64(len(snap)), int64(len(snap))/4)
	if err != nil {
		t.Fatalf("IndexSnapshotChunks: %v", err)
	}
	if len(chunks) < 2 {
		t.Fatalf("expected >=2 chunks, got %d", len(chunks))
	}
	for i, ch := range chunks {
		if len(ch.SHA256) != 64 {
			t.Fatalf("chunk %d missing 64-char SHA256 digest: %q", i, ch.SHA256)
		}
	}

	// Sequential baseline.
	seqPath := filepath.Join(t.TempDir(), "seq.sqlite")
	used := false
	if err := Restore(t.Context(), seqPath, pos, func() (io.ReadCloser, error) {
		if used {
			return nil, io.EOF
		}
		used = true
		return io.NopCloser(bytes.NewReader(snap)), nil
	}); err != nil {
		t.Fatalf("sequential Restore: %v", err)
	}

	// Parallel ranged restore.
	parPath := filepath.Join(t.TempDir(), "par.sqlite")
	openRange := func(_ context.Context, off, length int64) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(snap[off : off+length])), nil
	}
	tr, err := RestoreParallelSnapshot(t.Context(), parPath, pos, int64(len(snap)), chunks, openRange)
	if err != nil {
		t.Fatalf("RestoreParallelSnapshot: %v", err)
	}
	if tr.Pos() != pos {
		t.Fatalf("tracker pos mismatch: got %v want %v", tr.Pos(), pos)
	}
	seqBytes, _ := os.ReadFile(seqPath)
	parBytes, _ := os.ReadFile(parPath)
	if sha256.Sum256(seqBytes) != sha256.Sum256(parBytes) {
		t.Fatal("parallel restored DB differs from sequential restore")
	}

	// ApplyMore on top of parallel-restored tracker must match sequential Encode.
	deltaPage := bytes.Repeat([]byte{0x55}, PageSize)
	var deltaBuf bytes.Buffer
	if err := tr.Encode(&deltaBuf, uint32(256), map[uint32][]byte{1: deltaPage}); err != nil {
		t.Fatalf("delta Encode: %v", err)
	}
	deltaUsed := false
	tr2, err := RestoreParallelSnapshot(t.Context(), filepath.Join(t.TempDir(), "par2.sqlite"), pos, int64(len(snap)), chunks, openRange)
	if err != nil {
		t.Fatal(err)
	}
	par2Path := filepath.Join(t.TempDir(), "par2_apply.sqlite")
	if err := os.WriteFile(par2Path, parBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := tr2.ApplyMore(t.Context(), par2Path, tr.Pos(), func() (io.ReadCloser, error) {
		if deltaUsed {
			return nil, io.EOF
		}
		deltaUsed = true
		return io.NopCloser(bytes.NewReader(deltaBuf.Bytes())), nil
	}); err != nil {
		t.Fatalf("ApplyMore: %v", err)
	}
	end := func() (io.ReadCloser, error) { return nil, io.EOF }
	if err := tr2.ApplyMore(t.Context(), par2Path, ltx.Pos{TXID: tr.Pos().TXID + 1}, end); err == nil {
		t.Fatal("expected ApplyMore to fail when deltas are missing")
	}

	// Corrupt byte inside a chunk must fail checksum verification.
	badSnap := bytes.Clone(snap)
	badSnap[chunks[0].Offset+chunks[0].Length-1] ^= 0x01
	badOpen := func(_ context.Context, off, length int64) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(badSnap[off : off+length])), nil
	}
	if _, err := RestoreParallelSnapshot(t.Context(), filepath.Join(t.TempDir(), "bad.sqlite"), pos, int64(len(badSnap)), chunks, badOpen); err == nil {
		t.Fatal("expected corrupted chunk to fail RestoreParallelSnapshot")
	}

	// Missing chunk must fail completeness check.
	if _, err := RestoreParallelSnapshot(t.Context(), filepath.Join(t.TempDir(), "miss.sqlite"), pos, int64(len(snap)), chunks[:len(chunks)-1], openRange); err == nil {
		t.Fatal("expected missing chunk to fail RestoreParallelSnapshot")
	}

	// Overlapping chunk bounds must be rejected up front.
	overlap := append([]SnapshotChunk(nil), chunks...)
	overlap[1].Offset = overlap[0].Offset + overlap[0].Length - 1
	if _, err := RestoreParallelSnapshot(t.Context(), filepath.Join(t.TempDir(), "overlap.sqlite"), pos, int64(len(snap)), overlap, openRange); err == nil {
		t.Fatal("expected overlapping chunks to fail RestoreParallelSnapshot")
	}

	// Missing chunk SHA-256 must be rejected up front.
	noHash := append([]SnapshotChunk(nil), chunks...)
	noHash[0].SHA256 = ""
	if _, err := RestoreParallelSnapshot(t.Context(), filepath.Join(t.TempDir(), "nohash.sqlite"), pos, int64(len(snap)), noHash, openRange); err == nil {
		t.Fatal("expected missing chunk SHA-256 to fail RestoreParallelSnapshot")
	}

	// Duplicate pgno across two disjoint valid chunks must fail cleanly without a data race.
	c0 := snap[chunks[0].Offset : chunks[0].Offset+chunks[0].Length]
	dupFile := make([]byte, 0, ltx.HeaderSize+2*len(c0)+ltx.TrailerSize)
	dupFile = append(dupFile, snap[:ltx.HeaderSize]...)
	dupFile = append(dupFile, c0...)
	dupFile = append(dupFile, c0...)
	dupFile = append(dupFile, snap[len(snap)-ltx.TrailerSize:]...)
	dupChunks := []SnapshotChunk{
		{Offset: ltx.HeaderSize, Length: int64(len(c0)), SHA256: chunks[0].SHA256},
		{Offset: ltx.HeaderSize + int64(len(c0)), Length: int64(len(c0)), SHA256: chunks[0].SHA256},
	}
	dupOpen := func(_ context.Context, off, length int64) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(dupFile[off : off+length])), nil
	}
	if _, err := RestoreParallelSnapshot(t.Context(), filepath.Join(t.TempDir(), "dup.sqlite"), pos, int64(len(dupFile)), dupChunks, dupOpen); err == nil {
		t.Fatal("expected duplicate pgno across disjoint chunks to fail RestoreParallelSnapshot")
	}
}
