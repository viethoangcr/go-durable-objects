package ltxlog

import (
	"encoding/binary"
	"fmt"
	"hash"
	"hash/crc64"
	"io"
	"sync"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"
)

type pageIndexEntry struct {
	pgno   uint32
	offset int64
	size   int64
}

// pooledEncoder writes LTX v3 files matching github.com/superfly/ltx.Encoder
// byte-for-byte while reusing the 128 KiB lz4.Compressor table, compress
// buffer, CRC64 hasher, and page index slice across commits.
type pooledEncoder struct {
	w           io.Writer
	header      ltx.Header
	trailer     ltx.Trailer
	hash        hash.Hash64
	n           int64
	prevPgno    uint32
	compressor  lz4.Compressor
	compressBuf []byte
	index       []pageIndexEntry
	varintBuf   [3 * binary.MaxVarintLen64]byte
	sizeBuf     [4]byte
	pgnos       []uint32
}

var (
	crc64ISOTable = crc64.MakeTable(crc64.ISO)
	encoderPool   = sync.Pool{
		New: func() any {
			return &pooledEncoder{
				hash:        crc64.New(crc64ISOTable),
				compressBuf: make([]byte, lz4.CompressBlockBound(PageSize)),
				index:       make([]pageIndexEntry, 0, 32),
				pgnos:       make([]uint32, 0, 32),
			}
		},
	}
)

func acquireEncoder(w io.Writer) *pooledEncoder {
	enc := encoderPool.Get().(*pooledEncoder)
	enc.w = w
	enc.header = ltx.Header{}
	enc.trailer = ltx.Trailer{}
	enc.hash.Reset()
	enc.n = 0
	enc.prevPgno = 0
	enc.index = enc.index[:0]
	enc.pgnos = enc.pgnos[:0]
	return enc
}

func releaseEncoder(enc *pooledEncoder) {
	enc.w = nil
	if cap(enc.index) > 4096 {
		enc.index = make([]pageIndexEntry, 0, 32)
	}
	if cap(enc.pgnos) > 4096 {
		enc.pgnos = make([]uint32, 0, 32)
	}
	encoderPool.Put(enc)
}

func (enc *pooledEncoder) write(b []byte) error {
	n, err := enc.w.Write(b)
	if err == nil && n < len(b) {
		err = io.ErrShortWrite
	}
	_, _ = enc.hash.Write(b[:n])
	enc.n += int64(n)
	return err
}

func (enc *pooledEncoder) encodeHeader(hdr ltx.Header) error {
	if err := hdr.Validate(); err != nil {
		return err
	}
	enc.header = hdr
	b, err := hdr.MarshalBinary()
	if err != nil {
		return fmt.Errorf("marshal header: %w", err)
	}
	if err := enc.write(b); err != nil {
		return fmt.Errorf("write header: %w", err)
	}
	return nil
}

func (enc *pooledEncoder) encodePage(pgno uint32, data []byte) error {
	hdr := ltx.PageHeader{Pgno: pgno}
	if hdr.Pgno > enc.header.Commit {
		return fmt.Errorf("page number %d out-of-bounds for commit size %d", hdr.Pgno, enc.header.Commit)
	}
	if err := hdr.Validate(); err != nil {
		return err
	}
	if uint32(len(data)) != enc.header.PageSize {
		return fmt.Errorf("invalid page buffer size: %d, expecting %d", len(data), enc.header.PageSize)
	}
	lockPgno := ltx.LockPgno(enc.header.PageSize)
	if hdr.Pgno == lockPgno {
		return fmt.Errorf("cannot encode lock page: pgno=%d", hdr.Pgno)
	}
	if enc.header.IsSnapshot() {
		if enc.prevPgno == 0 && hdr.Pgno != 1 {
			return fmt.Errorf("snapshot transaction file must start with page number 1")
		}
		if enc.prevPgno == lockPgno-1 {
			if hdr.Pgno != enc.prevPgno+2 {
				return fmt.Errorf("nonsequential page numbers in snapshot transaction (skip lock page): %d,%d", enc.prevPgno, hdr.Pgno)
			}
		} else if enc.prevPgno != 0 && hdr.Pgno != enc.prevPgno+1 {
			return fmt.Errorf("nonsequential page numbers in snapshot transaction: %d,%d", enc.prevPgno, hdr.Pgno)
		}
	} else if enc.prevPgno >= hdr.Pgno {
		return fmt.Errorf("out-of-order page numbers: %d,%d", enc.prevPgno, hdr.Pgno)
	}

	offset := enc.n
	n, err := enc.compressor.CompressBlock(data, enc.compressBuf)
	if err != nil {
		return fmt.Errorf("compress page data: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("lz4 block compression failed")
	}

	hdr.Flags |= ltx.PageHeaderFlagSize
	b, err := hdr.MarshalBinary()
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	if err := enc.write(b); err != nil {
		return fmt.Errorf("write page header: %w", err)
	}

	binary.BigEndian.PutUint32(enc.sizeBuf[:], uint32(n))
	if err := enc.write(enc.sizeBuf[:]); err != nil {
		return fmt.Errorf("write data size: %w", err)
	}

	writeData := enc.compressBuf[:n]
	written, err := enc.w.Write(writeData)
	if err != nil {
		return fmt.Errorf("write page data: %w", err)
	}
	if written < len(writeData) {
		return fmt.Errorf("write page data: %w", io.ErrShortWrite)
	}
	_, _ = enc.hash.Write(data) // LTX hashes uncompressed page bytes
	enc.n += int64(len(writeData))

	enc.prevPgno = hdr.Pgno
	enc.index = append(enc.index, pageIndexEntry{
		pgno:   hdr.Pgno,
		offset: offset,
		size:   enc.n - offset,
	})
	return nil
}

func (enc *pooledEncoder) close(postApply ltx.Checksum) (ltx.Pos, error) {
	enc.trailer.PostApplyChecksum = postApply

	b0, err := (&ltx.PageHeader{}).MarshalBinary()
	if err != nil {
		return ltx.Pos{}, fmt.Errorf("marshal empty page header: %w", err)
	}
	if err := enc.write(b0); err != nil {
		return ltx.Pos{}, fmt.Errorf("write empty page header: %w", err)
	}

	// Page index: varint tuples (pgno, offset, size), terminal 0, big-endian uint64 size.
	indexOffset := enc.n
	buf := enc.varintBuf[:0]
	for _, elem := range enc.index {
		buf = binary.AppendUvarint(buf[:0], uint64(elem.pgno))
		buf = binary.AppendUvarint(buf, uint64(elem.offset))
		buf = binary.AppendUvarint(buf, uint64(elem.size))
		if err := enc.write(buf); err != nil {
			return ltx.Pos{}, fmt.Errorf("write page index element: %w", err)
		}
	}
	buf = binary.AppendUvarint(buf[:0], 0)
	if err := enc.write(buf); err != nil {
		return ltx.Pos{}, fmt.Errorf("write page index pgno: %w", err)
	}
	buf = binary.BigEndian.AppendUint64(buf[:0], uint64(enc.n-indexOffset))
	if err := enc.write(buf); err != nil {
		return ltx.Pos{}, fmt.Errorf("write page index size: %w", err)
	}

	b1, err := enc.trailer.MarshalBinary()
	if err != nil {
		return ltx.Pos{}, fmt.Errorf("marshal trailer: %w", err)
	}
	_, _ = enc.hash.Write(b1[:ltx.TrailerChecksumOffset])
	enc.n += int64(ltx.TrailerChecksumOffset)
	enc.trailer.FileChecksum = ltx.ChecksumFlag | ltx.Checksum(enc.hash.Sum64())
	if err := enc.trailer.Validate(enc.header); err != nil {
		return ltx.Pos{}, fmt.Errorf("validate trailer: %w", err)
	}
	if enc.header.Commit == 0 && enc.trailer.PostApplyChecksum != ltx.ChecksumFlag {
		return ltx.Pos{}, fmt.Errorf("post-apply checksum must be empty for zero-length database")
	}

	b1, err = enc.trailer.MarshalBinary()
	if err != nil {
		return ltx.Pos{}, fmt.Errorf("marshal trailer: %w", err)
	}
	n, err := enc.w.Write(b1)
	if err != nil {
		return ltx.Pos{}, fmt.Errorf("write trailer: %w", err)
	}
	if n < len(b1) {
		return ltx.Pos{}, fmt.Errorf("write trailer: %w", io.ErrShortWrite)
	}
	return ltx.Pos{
		TXID:              enc.header.MaxTXID,
		PostApplyChecksum: enc.trailer.PostApplyChecksum,
	}, nil
}
