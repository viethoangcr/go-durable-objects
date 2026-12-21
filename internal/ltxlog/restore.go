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
	"sync"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"
)

var (
	bufioReaderPool = sync.Pool{
		New: func() any { return bufio.NewReaderSize(nil, 4096) },
	}
	pageBufPool = sync.Pool{
		New: func() any { return new([PageSize]byte) },
	}
)

// Restore calls next for the manifest's snapshot then each contiguous delta
// until io.EOF, closing one reader before requesting another. Only expose a
// complete database at the expected head, never overwrite an existing file.
func Restore(ctx context.Context, path string, head ltx.Pos, next func() (io.ReadCloser, error)) error {
	return new(Tracker).Restore(ctx, path, head, next)
}

// Restore retains the verified page checksums for checking subsequent batches.
func (t *Tracker) Restore(ctx context.Context, path string, head ltx.Pos, next func() (io.ReadCloser, error)) error {
	if head.TXID == 0 {
		return errors.New("missing restore head")
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".restore-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	*t = Tracker{sum: ltx.ChecksumFlag}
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
	br := bufioReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	defer func() {
		br.Reset(nil)
		bufioReaderPool.Put(br)
	}()
	dec := ltx.NewDecoder(br)
	dec.SetRetainPageIndex(false)
	if err := dec.DecodeHeader(); err != nil {
		return err
	}
	h := dec.Header()
	if h.PageSize != PageSize || h.Commit == 0 || h.Commit > MaxPages || h.NoChecksum() {
		return errors.New("unsupported LTX page size, database size or checksum mode")
	}
	if h.PreApplyPos() != t.pos || h.MaxTXID > last {
		return ltx.NewPosMismatchError(t.pos)
	}

	pagePtr := pageBufPool.Get().(*[PageSize]byte)
	defer pageBufPool.Put(pagePtr)
	page := pagePtr[:]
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
		if err := t.replace(ph.Pgno, page); err != nil {
			return err
		}
		if f != nil {
			if _, err := f.WriteAt(page, int64(ph.Pgno-1)*PageSize); err != nil {
				return err
			}
		}
		prev = ph.Pgno
	}
	if h.IsSnapshot() && prev != h.Commit {
		return errors.New("incomplete LTX snapshot")
	}
	if err := dec.Close(); err != nil {
		return err
	}
	if err := t.truncate(h.Commit); err != nil {
		return err
	}
	if dec.Trailer().PostApplyChecksum != t.sum {
		return ltx.ErrChecksumMismatch
	}
	t.pos = dec.PostApplyPos()
	if f == nil {
		return nil
	}
	return f.Truncate(int64(h.Commit) * PageSize)
}

// Verify advances the publication tracker exactly as restore would, including
// page growth, truncation and resulting database checksum. Discard on failure.
func (t *Tracker) Verify(ctx context.Context, r io.Reader, next ltx.Pos) error {
	return t.Apply(ctx, nil, r, next)
}

// Apply also folds the verified pages into a private compaction image. It
// must not be read until publication succeeds. Discard both on failure.
func (t *Tracker) Apply(ctx context.Context, image *os.File, r io.Reader, next ltx.Pos) error {
	if err := t.apply(ctx, image, r, next.TXID); err != nil {
		return err
	}
	if t.pos != next {
		return ltx.NewPosMismatchError(t.pos)
	}
	return nil
}
