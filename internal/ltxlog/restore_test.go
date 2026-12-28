package ltxlog

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/superfly/ltx"
)

// Write structurally valid files, including ones whose database position or
// claimed size disagrees with the actual history.
func batch(t *testing.T, h ltx.Header, page []byte, sum ltx.Checksum) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(h); err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, page); err != nil {
		t.Fatal(err)
	}
	enc.SetPostApplyChecksum(sum)
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func source(files ...[]byte) func() (io.ReadCloser, error) {
	return func() (io.ReadCloser, error) {
		if len(files) == 0 {
			return nil, io.EOF
		}
		r := bytes.NewReader(files[0])
		files = files[1:]
		return io.NopCloser(r), nil
	}
}

func TestRestoreRejectsIncompleteOrDivergentHistory(t *testing.T) {
	a, b := make([]byte, PageSize), bytes.Repeat([]byte{1}, PageSize)
	pre, post := ltx.ChecksumPage(1, a), ltx.ChecksumPage(1, b)
	h := ltx.Header{Version: ltx.Version, PageSize: PageSize, Commit: 1, MinTXID: 1, MaxTXID: 2}
	snapshot := batch(t, h, a, pre)
	h.Commit = 2
	shortSnapshot := batch(t, h, a, pre)
	h.Commit = 1
	h.MinTXID, h.MaxTXID, h.PreApplyChecksum = 3, 3, pre
	delta := batch(t, h, b, post)
	wrongPost := batch(t, h, b, post^1)
	h.PreApplyChecksum ^= 1
	wrongPre := batch(t, h, b, post)
	h.PreApplyChecksum = pre
	h.MinTXID = 2
	overlap := batch(t, h, b, post)
	h.MinTXID, h.MaxTXID = 4, 4
	gap := batch(t, h, b, post)
	corrupt := bytes.Clone(delta)
	corrupt[len(corrupt)-1] ^= 1
	oversize := bytes.Clone(delta)
	binary.BigEndian.PutUint32(oversize[ltx.HeaderSize+ltx.PageHeaderSize:], ^uint32(0))

	head := ltx.NewPos(3, post)
	for _, tc := range []struct {
		name  string
		head  ltx.Pos
		files [][]byte
	}{
		{"no snapshot", head, [][]byte{delta}},
		{"short snapshot", ltx.NewPos(2, pre), [][]byte{shortSnapshot}},
		{"missing tail", head, [][]byte{snapshot}},
		{"gap", ltx.NewPos(4, post), [][]byte{snapshot, gap}},
		{"overlap", head, [][]byte{snapshot, overlap}},
		{"pre checksum", head, [][]byte{snapshot, wrongPre}},
		{"computed checksum", ltx.NewPos(3, post^1), [][]byte{snapshot, wrongPost}},
		{"manifest checksum", ltx.NewPos(3, post^1), [][]byte{snapshot, delta}},
		{"past head", ltx.NewPos(2, pre), [][]byte{snapshot, delta}},
		{"file checksum", head, [][]byte{snapshot, corrupt}},
		{"partial file", head, [][]byte{snapshot, delta[:len(delta)-1]}},
		{"invalid block length", head, [][]byte{snapshot, oversize}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := Restore(t.Context(), filepath.Join(dir, "db"), tc.head, source(tc.files...)); err == nil {
				t.Fatal("accepted invalid history")
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
				t.Fatalf("exposed partial restore: %v (%v)", entries, err)
			}
		})
	}
	path := filepath.Join(t.TempDir(), "db")
	if err := Restore(t.Context(), path, head, source(snapshot, delta)); err != nil {
		t.Fatal(err)
	}
	if err := Restore(t.Context(), path, ltx.NewPos(2, pre), source(snapshot)); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected exclusive publish, got %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(b, got) {
		t.Fatalf("restored wrong page: %v", err)
	}
}

func TestRestoreCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := Restore(ctx, filepath.Join(t.TempDir(), "unused"), ltx.NewPos(1, ltx.ChecksumFlag), source())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("restore: %v", err)
	}
}

// A damaged input must fail the named check, before anything later rejects it:
// the block check in particular stops the decoder allocating a claimed size.
func TestDamagedInputRejected(t *testing.T) {
	page := make([]byte, PageSize)
	sum := ltx.ChecksumPage(1, page)
	good := batch(t, ltx.Header{Version: ltx.Version, PageSize: PageSize, Commit: 1, MinTXID: 1, MaxTXID: 1}, page, sum)
	for _, tc := range []struct {
		name, want   string
		offset       int
		damagedValue uint32
	}{
		{"header page size", "unsupported LTX page size", 8, 2 * PageSize},
		{"page block size", "invalid LTX v3 page block", ltx.HeaderSize + ltx.PageHeaderSize, ^uint32(0)},
		{"page order", "invalid LTX page order or number: 2", ltx.HeaderSize, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			damaged := bytes.Clone(good)
			binary.BigEndian.PutUint32(damaged[tc.offset:], tc.damagedValue)
			restore := Restore(t.Context(), filepath.Join(t.TempDir(), "db"), ltx.NewPos(1, sum), source(damaged))
			compact := Compact(t.Context(), io.Discard, [][]byte{damaged})
			for _, err := range []error{restore, compact} {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("got %v, want %q", err, tc.want)
				}
			}
		})
	}
}
