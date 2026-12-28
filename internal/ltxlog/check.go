package ltxlog

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"
)

// checkHeader rejects an LTX file this package does not replay.
func checkHeader(h ltx.Header) error {
	if h.PageSize != PageSize || h.Commit == 0 || h.Commit > MaxPages || h.NoChecksum() {
		return errors.New("unsupported LTX page size, database size or checksum mode")
	}
	return nil
}

// checkPageBlock checks the next page block without consuming it. Call it
// before every DecodePage: ltx v0.5.3 allocates the encoded block size before
// reading it, so a damaged length could request GiBs of RAM.
func checkPageBlock(br *bufio.Reader) error {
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
	return nil
}

// checkPageOrder requires ascending page numbers within the database size, and
// no gaps in a snapshot. prev is 0 for the first page.
func checkPageOrder(h ltx.Header, prev, pgno uint32) error {
	if pgno <= prev || pgno > h.Commit || (h.IsSnapshot() && pgno != prev+1) {
		return fmt.Errorf("invalid LTX page order or number: %d", pgno)
	}
	return nil
}
