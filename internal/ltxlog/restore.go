package ltxlog

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"
)

// Restore calls next for the manifest's snapshot then each contiguous delta
// until io.EOF, closing one reader before requesting another. Only expose a
// complete database at the expected head, never overwrite an existing file.
func Restore(ctx context.Context, path string, head ltx.Pos, next func() (io.ReadCloser, error)) error {
	if head.TXID == 0 {
		return errors.New("missing restore head")
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".restore-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	t := Tracker{sum: ltx.ChecksumFlag}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		r, err := next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		err = t.apply(ctx, f, r, head.TXID)
		if err := errors.Join(err, r.Close()); err != nil {
			return fmt.Errorf("restore after %s: %w", t.pos, err)
		}
	}
	if t.pos != head {
		return ltx.NewPosMismatchError(t.pos)
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Link(f.Name(), path)
}

func (t *Tracker) apply(ctx context.Context, f *os.File, r io.Reader, last ltx.TXID) error {
	br := bufio.NewReader(r)
	dec := ltx.NewDecoder(br)
	if err := decode(ctx, br, dec, t.pos, last, func(pgno uint32, page []byte) error {
		if err := t.replace(pgno, page); err != nil {
			return err
		}
		_, err := f.WriteAt(page, int64(pgno-1)*PageSize)
		return err
	}); err != nil {
		return err
	}
	commit := dec.Header().Commit
	if err := t.truncate(commit); err != nil {
		return err
	}
	if dec.Trailer().PostApplyChecksum != t.sum {
		return ltx.ErrChecksumMismatch
	}
	t.pos = dec.PostApplyPos()
	return f.Truncate(int64(commit) * PageSize)
}

// Verify checks an outgoing batch with the same bounded decoder as restore.
// The LTX file checksum covers uncompressed pages, not their wire encoding.
func Verify(ctx context.Context, r io.Reader, base, next ltx.Pos) error {
	br := bufio.NewReader(r)
	dec := ltx.NewDecoder(br)
	if err := decode(ctx, br, dec, base, next.TXID, nil); err != nil {
		return err
	}
	if dec.PostApplyPos() != next {
		return ltx.NewPosMismatchError(dec.PostApplyPos())
	}
	return nil
}

func decode(ctx context.Context, br *bufio.Reader, dec *ltx.Decoder, base ltx.Pos, last ltx.TXID, visit func(uint32, []byte) error) error {
	dec.SetRetainPageIndex(false)
	if err := dec.DecodeHeader(); err != nil {
		return err
	}
	h := dec.Header()
	if h.PageSize != PageSize || h.Commit == 0 || h.Commit > MaxPages || h.NoChecksum() {
		return errors.New("unsupported LTX page size, database size or checksum mode")
	}
	if h.PreApplyPos() != base || h.MaxTXID > last {
		return ltx.NewPosMismatchError(base)
	}

	page := make([]byte, PageSize)
	var prev uint32
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// v0.5.3 allocates the encoded block size before reading it. Check
		// the v3 prefix first so a damaged length cannot request GiBs of RAM.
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
		if ph.Pgno <= prev || ph.Pgno > h.Commit || (h.IsSnapshot() && ph.Pgno != prev+1) {
			return fmt.Errorf("invalid LTX page order or number: %d", ph.Pgno)
		}
		if visit != nil {
			if err := visit(ph.Pgno, page); err != nil {
				return err
			}
		}
		prev = ph.Pgno
	}
	if h.IsSnapshot() && prev != h.Commit {
		return errors.New("incomplete LTX snapshot")
	}
	return dec.Close()
}
