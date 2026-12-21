package sqlite

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
)

var walBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 8*frameSize)
		return &b
	},
}

const (
	walVersion = 3007000
	headerSize = 32
	frameSize  = 24 + ltxlog.PageSize
	// Bound a capture even with a corrupt wal-index or repeated page writes.
	maxWALBytes = 64 << 20
)

type checksum [2]uint32

func (c checksum) add(order binary.ByteOrder, b []byte) checksum {
	for len(b) > 0 {
		c[0] += order.Uint32(b) + c[1]
		c[1] += order.Uint32(b[4:]) + c[0]
		b = b[8:]
	}
	return c
}

func readSum(order binary.ByteOrder, b []byte) checksum {
	return checksum{order.Uint32(b), order.Uint32(b[4:])}
}

type tail struct {
	frames uint32
	salt   uint64
	sum    checksum
}

func (t tail) size() int64 { return headerSize + int64(t.frames)*frameSize }

// capture runs synchronously after COMMIT on the sole connection. File length
// is not a commit boundary: spilled, rolled-back frames can remain past it.
// SQLite's two native-endian WalIndexHdr copies identify the committed prefix.
func (t *tail) capture(wal, shm io.ReaderAt) (map[uint32][]byte, uint32, error) {
	pages, commit, _, err := t.captureWithBuf(wal, shm, nil)
	return pages, commit, err
}

func (t *tail) captureWithBuf(wal, shm io.ReaderAt, scratch []byte) (map[uint32][]byte, uint32, []byte, error) {
	var index [96]byte
	if _, err := shm.ReadAt(index[:], 0); err != nil {
		return nil, 0, scratch, fmt.Errorf("read wal-index: %w", err)
	}
	native, be := binary.NativeEndian, binary.BigEndian
	if !bytes.Equal(index[:48], index[48:]) || native.Uint32(index[:]) != walVersion || index[12] != 1 ||
		(checksum{}).add(native, index[:40]) != readSum(native, index[40:]) {
		return nil, 0, scratch, errors.New("invalid wal-index header")
	}
	end := tail{
		frames: native.Uint32(index[16:]),
		salt:   be.Uint64(index[32:]), // copied byte-for-byte from WAL
		sum:    readSum(native, index[24:]),
	}
	if end.frames == 0 && t.frames == 0 {
		return nil, 0, scratch, nil
	}
	commit := native.Uint32(index[20:])
	if native.Uint16(index[14:]) != ltxlog.PageSize || commit == 0 || commit > ltxlog.MaxPages ||
		end.frames < t.frames || end.size() > maxWALBytes || (t.frames != 0 && end.salt != t.salt) {
		return nil, 0, scratch, errors.New("unexpected wal-index size or generation")
	}
	if end.frames == t.frames {
		if end != *t {
			return nil, 0, scratch, errors.New("wal-index changed without a transaction")
		}
		return nil, 0, scratch, nil
	}

	var header [headerSize]byte
	if _, err := wal.ReadAt(header[:], 0); err != nil {
		return nil, 0, scratch, fmt.Errorf("read WAL header: %w", err)
	}
	magic := be.Uint32(header[:])
	if magic&^1 != 0x377f0682 || byte(magic&1) != index[13] || be.Uint32(header[4:]) != walVersion ||
		be.Uint32(header[8:]) != ltxlog.PageSize || be.Uint64(header[16:]) != end.salt {
		return nil, 0, scratch, errors.New("invalid WAL header or salts")
	}
	var order binary.ByteOrder = binary.LittleEndian
	if magic&1 != 0 {
		order = be
	}
	sum := (checksum{}).add(order, header[:24])
	if sum != readSum(be, header[24:]) {
		return nil, 0, scratch, errors.New("WAL header checksum mismatch")
	}
	if t.frames != 0 {
		sum = t.sum
	}
	need := int(end.size() - t.size())
	buf := scratch
	if cap(buf) >= need {
		buf = buf[:need]
	} else {
		buf = make([]byte, need)
	}
	if _, err := wal.ReadAt(buf, t.size()); err != nil {
		return nil, 0, buf, fmt.Errorf("read committed WAL frames: %w", err)
	}
	pages := make(map[uint32][]byte)
	cur := buf
	for len(cur) != 0 {
		frame := cur[:frameSize]
		cur = cur[frameSize:]
		pgno, size := be.Uint32(frame), be.Uint32(frame[4:])
		if pgno == 0 || pgno > ltxlog.MaxPages || be.Uint64(frame[8:]) != end.salt {
			return nil, 0, buf, errors.New("invalid WAL frame page or salts")
		}
		if (len(cur) != 0 && size != 0) || (len(cur) == 0 && size != commit) {
			return nil, 0, buf, errors.New("unexpected WAL commit boundary")
		}
		sum = sum.add(order, frame[:8]).add(order, frame[24:])
		if sum != readSum(be, frame[16:]) {
			return nil, 0, buf, errors.New("WAL frame checksum mismatch")
		}
		pages[pgno] = frame[24:] // last frame for a dirty page wins
	}
	if sum != end.sum {
		return nil, 0, buf, errors.New("WAL does not match wal-index")
	}
	*t = end
	return pages, commit, buf, nil
}
