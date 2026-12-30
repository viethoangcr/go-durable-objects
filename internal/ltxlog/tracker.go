// Package ltxlog encodes SQLite page changes and replays committed LTX v3 files.
package ltxlog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"time"

	"github.com/superfly/ltx"
)

// v1 fixes SQLite pages at 4 KiB and caps an actor at 1 GiB, below the
// SQLite lock page. The rolling checksum table occupies at most 2 MiB.
const (
	PageSize = 4096
	MaxPages = (1 << 30) / PageSize
)

// Tracker follows a database position and the checksum of each page.
type Tracker struct {
	pos   ltx.Pos
	pages []ltx.Checksum
	sum   ltx.Checksum
}

// Open verifies a closed, checkpointed local database against the supplied
// head. A new actor starts at the zero position with no existing data.
func Open(path string, head ltx.Pos) (*Tracker, error) {
	t := &Tracker{pos: head, sum: ltx.ChecksumFlag}
	info, err := os.Stat(path)
	if head.IsZero() && (errors.Is(err, os.ErrNotExist) || err == nil && info.Size() == 0) {
		return t, nil
	}
	if err != nil {
		return nil, err
	}
	size := info.Size()
	if head.TXID == 0 || size == 0 || size%PageSize != 0 || size > MaxPages*PageSize {
		return nil, errors.New("invalid database size or position")
	}
	n := uint32(size / PageSize)
	t.pages = make([]ltx.Checksum, n)
	if _, err := ltx.ChecksumPages(path, PageSize, n, 1, t.pages); err != nil {
		return nil, err
	}
	for _, sum := range t.pages {
		t.sum = ltx.ChecksumFlag | (t.sum ^ sum)
	}
	if t.sum != head.PostApplyChecksum {
		return nil, ltx.ErrChecksumMismatch
	}
	return t, nil
}

// Pos returns the current position.
func (t *Tracker) Pos() ltx.Pos { return t.pos }

// Pages returns the database size in pages at Pos.
func (t *Tracker) Pages() uint32 { return uint32(len(t.pages)) }

// Snapshot streams the folded LTX cache in page order, checking the image
// against the published tracker rather than reading speculative SQLite state.
func (t *Tracker) Snapshot(ctx context.Context, w io.Writer, image *os.File, at time.Time) error {
	enc := acquireEncoder(w)
	defer releaseEncoder(enc)
	if err := enc.encodeHeader(ltx.Header{Version: ltx.Version, PageSize: PageSize,
		Commit: uint32(len(t.pages)), MinTXID: 1, MaxTXID: t.pos.TXID, Timestamp: at.UnixMilli()}); err != nil {
		return err
	}
	pagePtr := pageBufPool.Get().(*[PageSize]byte)
	defer pageBufPool.Put(pagePtr)
	page := pagePtr[:]
	for i, sum := range t.pages {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := image.ReadAt(page, int64(i)*PageSize); err != nil {
			return err
		}
		pgno := uint32(i + 1)
		if ltx.ChecksumPage(pgno, page) != sum {
			return ltx.ErrChecksumMismatch
		}
		if err := enc.encodePage(pgno, page); err != nil {
			return err
		}
	}
	_, err := enc.close(t.pos.PostApplyChecksum)
	return err
}

// replace incorporates one page in ascending order. Growth must supply every
// new page; accepting gaps would let a partial snapshot create a sparse DB.
func (t *Tracker) replace(pgno uint32, data []byte) error {
	if pgno == 0 || pgno > uint32(len(t.pages))+1 || len(data) != PageSize {
		return fmt.Errorf("invalid or missing database page at %d", pgno)
	}
	if pgno > uint32(len(t.pages)) {
		t.pages = append(t.pages, 0)
	}
	sum := ltx.ChecksumPage(pgno, data)
	t.sum = ltx.ChecksumFlag | (t.sum ^ t.pages[pgno-1] ^ sum)
	t.pages[pgno-1] = sum
	return nil
}

func (t *Tracker) truncate(commit uint32) error {
	if commit > uint32(len(t.pages)) {
		return errors.New("missing final database pages")
	}
	for _, sum := range t.pages[commit:] {
		t.sum = ltx.ChecksumFlag | (t.sum ^ sum)
	}
	t.pages = t.pages[:commit]
	return nil
}

// Encode emits one committed transaction to a local writer. On error the
// caller must discard this tracker and any partial output, not retry in-place.
func (t *Tracker) Encode(w io.Writer, commit uint32, pages map[uint32][]byte) error {
	return t.encodeAt(w, commit, pages, time.Now().UnixMilli())
}

func (t *Tracker) encodeAt(w io.Writer, commit uint32, pages map[uint32][]byte, tsMillis int64) error {
	id := t.pos.TXID + 1
	if id == 0 || commit == 0 || commit > MaxPages {
		return errors.New("invalid LTX transaction or database size")
	}
	enc := acquireEncoder(w)
	defer releaseEncoder(enc)
	if err := enc.encodeHeader(ltx.Header{
		Version: ltx.Version, PageSize: PageSize, Commit: commit,
		MinTXID: id, MaxTXID: id, PreApplyChecksum: t.pos.PostApplyChecksum,
		Timestamp: tsMillis,
	}); err != nil {
		return err
	}
	for pgno := range pages {
		enc.pgnos = append(enc.pgnos, pgno)
	}
	slices.Sort(enc.pgnos)
	for _, pgno := range enc.pgnos {
		if pgno > commit { // A page dirtied before a shrink.
			break
		}
		data := pages[pgno]
		if err := t.replace(pgno, data); err != nil {
			return err
		}
		if err := enc.encodePage(pgno, data); err != nil {
			return err
		}
	}
	if err := t.truncate(commit); err != nil {
		return err
	}
	pos, err := enc.close(t.sum)
	if err != nil {
		return err
	}
	t.pos = pos
	return nil
}
