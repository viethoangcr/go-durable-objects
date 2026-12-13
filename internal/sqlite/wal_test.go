package sqlite

import (
	"bytes"
	"encoding/binary"
	"os"
	"testing"

	"github.com/superfly/ltx"
)

func readPrefix(t *testing.T, f *os.File, n int64) []byte {
	t.Helper()
	buf := make([]byte, n)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	return buf
}

func TestWALBoundaries(t *testing.T) {
	db := openDB(t, t.TempDir()+"/db", ltx.Pos{})
	write(t, db, "CREATE TABLE t(n); INSERT INTO t VALUES(1)")
	first := db.tail
	write(t, db, "UPDATE t SET n=2")
	wal := readPrefix(t, db.wal, db.tail.size())
	index := readPrefix(t, db.shm, 96)
	pages, _, err := first.capture(bytes.NewReader(wal), bytes.NewReader(index))
	if err != nil || len(pages) == 0 || first != db.tail {
		t.Fatalf("committed tail missing: %v", err)
	}

	// A capture starting at zero would silently merge two turns.
	var start tail
	if _, _, err := start.capture(bytes.NewReader(wal), bytes.NewReader(index)); err == nil {
		t.Fatal("ignored an intermediate commit marker")
	}
}

func TestInvalidWAL(t *testing.T) {
	db := openDB(t, t.TempDir()+"/db", ltx.Pos{})
	write(t, db, "CREATE TABLE t(n); INSERT INTO t VALUES(1)")
	wal := readPrefix(t, db.wal, db.tail.size())
	index := readPrefix(t, db.shm, 96)
	for _, tc := range []struct {
		name string
		pos  int
	}{
		{"magic", 0}, {"header checksum", 24}, {"salt", headerSize + 8},
		{"frame checksum", headerSize + 16}, {"page data", headerSize + 30},
		{"missing commit", len(wal) - frameSize + 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := bytes.Clone(wal)
			data[tc.pos] ^= 1
			expectBadWAL(t, data, index)
		})
	}
	expectBadWAL(t, wal[:31], index)
	expectBadWAL(t, wal[:len(wal)-1], index)
	expectBadWAL(t, wal, index[:95])
	index[48] ^= 1
	expectBadWAL(t, wal, index)
	// A self-consistent but oversized index must fail before allocation.
	binary.NativeEndian.PutUint32(index[16:], ^uint32(0))
	sealIndex(index)
	expectBadWAL(t, wal, index)
}

func expectBadWAL(t *testing.T, wal, index []byte) {
	t.Helper()
	var cursor tail
	if _, _, err := cursor.capture(bytes.NewReader(wal), bytes.NewReader(index)); err == nil || cursor != (tail{}) {
		t.Fatalf("accepted invalid WAL or moved cursor: %v, %+v", err, cursor)
	}
}

func sealIndex(index []byte) {
	sum := (checksum{}).add(binary.NativeEndian, index[:40])
	binary.NativeEndian.PutUint32(index[40:], sum[0])
	binary.NativeEndian.PutUint32(index[44:], sum[1])
	copy(index[48:], index[:48])
}

func TestDuplicateDirtyPage(t *testing.T) {
	db := openDB(t, t.TempDir()+"/db", ltx.Pos{})
	write(t, db, "CREATE TABLE t(n); INSERT INTO t VALUES(1)")
	wal := readPrefix(t, db.wal, db.tail.size())
	index := readPrefix(t, db.shm, 96)
	// SQLite often overwrites duplicate frames in place. Inject a second
	// revision using the actual WAL format, moving the commit marker to it.
	offset := len(wal) - frameSize
	wal = append(wal, wal[offset:]...)
	last := wal[offset+frameSize:]
	clear(wal[offset+4 : offset+8])
	last[50] ^= 1
	sum := readSum(binary.BigEndian, wal[offset-frameSize+16:])
	for _, frame := range [][]byte{wal[offset : offset+frameSize], last} {
		sum = sum.add(binary.NativeEndian, frame[:8]).add(binary.NativeEndian, frame[24:])
		binary.BigEndian.PutUint32(frame[16:], sum[0])
		binary.BigEndian.PutUint32(frame[20:], sum[1])
	}
	binary.NativeEndian.PutUint32(index[16:], db.tail.frames+1)
	binary.NativeEndian.PutUint32(index[24:], sum[0])
	binary.NativeEndian.PutUint32(index[28:], sum[1])
	sealIndex(index)
	var cursor tail
	pages, _, err := cursor.capture(bytes.NewReader(wal), bytes.NewReader(index))
	if err != nil || !bytes.Equal(pages[binary.BigEndian.Uint32(last)], last[24:]) {
		t.Fatalf("last page revision not retained: %v", err)
	}
}
