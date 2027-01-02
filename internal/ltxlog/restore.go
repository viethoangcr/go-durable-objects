package ltxlog

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/internal/diskbudget"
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

// ApplyMore opens an already-restored snapshot database at path and applies
// subsequent contiguous delta readers until io.EOF, verifying final head.
func (t *Tracker) ApplyMore(ctx context.Context, path string, head ltx.Pos, next func() (io.ReadCloser, error)) error {
	if head.TXID == 0 {
		return errors.New("missing restore head")
	}
	if t.pos == head {
		return nil
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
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
	return f.Close()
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
	if err := checkHeader(h); err != nil {
		return err
	}
	if h.PreApplyPos() != t.pos || h.MaxTXID > last {
		return ltx.NewPosMismatchError(t.pos)
	}

	if f != nil && int(h.Commit) > len(t.pages) {
		if err := diskbudget.Reserve(ctx, int64(h.Commit)*PageSize); err != nil {
			return err
		}
	}

	pagePtr := pageBufPool.Get().(*[PageSize]byte)
	defer pageBufPool.Put(pagePtr)
	page := pagePtr[:]
	var prev uint32
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := checkPageBlock(br); err != nil {
			return err
		}
		var ph ltx.PageHeader
		if err := dec.DecodePage(&ph, page); err == io.EOF {
			break
		} else if err != nil {
			return err
		}
		if err := checkPageOrder(h, prev, ph.Pgno); err != nil {
			return err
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
