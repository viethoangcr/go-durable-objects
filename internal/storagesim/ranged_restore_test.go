package storagesim

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
)

type snapChunk struct {
	startOff  int64
	endOff    int64
	startPgno uint32
	endPgno   uint32
	pages     int
}

// indexSnapshotChunks scans a standard LTX v3 snapshot and returns K
// page-aligned byte ranges without altering the LTX wire format.
func indexSnapshotChunks(path string, targetChunkBytes int64) (ltx.Header, ltx.Trailer, []snapChunk, error) {
	f, err := os.Open(path)
	if err != nil {
		return ltx.Header{}, ltx.Trailer{}, nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return ltx.Header{}, ltx.Trailer{}, nil, err
	}
	var hdrBuf [ltx.HeaderSize]byte
	if _, err := f.ReadAt(hdrBuf[:], 0); err != nil {
		return ltx.Header{}, ltx.Trailer{}, nil, err
	}
	var hdr ltx.Header
	if err := hdr.UnmarshalBinary(hdrBuf[:]); err != nil {
		return ltx.Header{}, ltx.Trailer{}, nil, err
	}
	var trBuf [ltx.TrailerSize]byte
	if _, err := f.ReadAt(trBuf[:], info.Size()-ltx.TrailerSize); err != nil {
		return ltx.Header{}, ltx.Trailer{}, nil, err
	}
	var trailer ltx.Trailer
	if err := trailer.UnmarshalBinary(trBuf[:]); err != nil {
		return ltx.Header{}, ltx.Trailer{}, nil, err
	}

	var chunks []snapChunk
	var cur snapChunk
	off := int64(ltx.HeaderSize)
	var phBuf [ltx.PageHeaderSize]byte
	var sizeBuf [4]byte
	for {
		if _, err := f.ReadAt(phBuf[:], off); err != nil {
			return ltx.Header{}, ltx.Trailer{}, nil, err
		}
		var ph ltx.PageHeader
		if err := ph.UnmarshalBinary(phBuf[:]); err != nil {
			return ltx.Header{}, ltx.Trailer{}, nil, err
		}
		if ph.IsZero() {
			if cur.pages > 0 {
				cur.endOff = off
				chunks = append(chunks, cur)
			}
			break
		}
		if ph.Flags&ltx.PageHeaderFlagSize == 0 {
			return ltx.Header{}, ltx.Trailer{}, nil, errors.New("expected PageHeaderFlagSize")
		}
		if _, err := f.ReadAt(sizeBuf[:], off+ltx.PageHeaderSize); err != nil {
			return ltx.Header{}, ltx.Trailer{}, nil, err
		}
		compLen := int64(binary.BigEndian.Uint32(sizeBuf[:]))
		nextOff := off + ltx.PageHeaderSize + 4 + compLen
		if cur.pages == 0 {
			cur = snapChunk{startOff: off, startPgno: ph.Pgno}
		}
		cur.endPgno = ph.Pgno
		cur.pages++
		off = nextOff
		if off-cur.startOff >= targetChunkBytes {
			cur.endOff = off
			chunks = append(chunks, cur)
			cur = snapChunk{}
		}
	}
	return hdr, trailer, chunks, nil
}

// parallelRangedRestore reads K byte ranges concurrently, decompresses LZ4 in
// parallel, writes pages via WriteAt, and validates PostApplyChecksum via
// commutative XOR of partial chunk checksums.
func parallelRangedRestore(snapPath, outPath string, hdr ltx.Header, trailer ltx.Trailer, chunks []snapChunk) error {
	src, err := os.Open(snapPath)
	if err != nil {
		return err
	}
	defer src.Close()
	out, err := os.OpenFile(outPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer out.Close()
	if err := out.Truncate(int64(hdr.Commit) * ltxlog.PageSize); err != nil {
		return err
	}

	partials := make([]ltx.Checksum, len(chunks))
	errs := make([]error, len(chunks))
	var wg sync.WaitGroup
	for idx, ch := range chunks {
		wg.Go(func() {
			n := ch.endOff - ch.startOff
			buf := make([]byte, n)
			if _, err := io.ReadFull(io.NewSectionReader(src, ch.startOff, n), buf); err != nil {
				errs[idx] = err
				return
			}
			var page [ltxlog.PageSize]byte
			var local ltx.Checksum
			off := 0
			for off < len(buf) {
				var ph ltx.PageHeader
				if err := ph.UnmarshalBinary(buf[off : off+ltx.PageHeaderSize]); err != nil {
					errs[idx] = err
					return
				}
				off += ltx.PageHeaderSize
				compLen := int(binary.BigEndian.Uint32(buf[off : off+4]))
				off += 4
				dn, err := lz4.UncompressBlock(buf[off:off+compLen], page[:])
				if err != nil || dn != ltxlog.PageSize {
					errs[idx] = fmt.Errorf("lz4 decode pgno %d: dn=%d err=%w", ph.Pgno, dn, err)
					return
				}
				off += compLen
				if _, err := out.WriteAt(page[:], int64(ph.Pgno-1)*ltxlog.PageSize); err != nil {
					errs[idx] = err
					return
				}
				local ^= ltx.ChecksumPage(ph.Pgno, page[:])
			}
			partials[idx] = local
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return err
	}
	var combined ltx.Checksum
	for _, p := range partials {
		combined ^= p
	}
	got := ltx.ChecksumFlag | combined
	if got != trailer.PostApplyChecksum {
		return fmt.Errorf("parallel XOR checksum mismatch: got %x want %x", got, trailer.PostApplyChecksum)
	}
	return out.Close()
}

func sha256File(t *testing.T, path string) [32]byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatal(err)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func buildSnapshotOfSize(t *testing.T, ctx context.Context, targetBytes int) (snapPath string, dbPath string, snapBytes int64) {
	t.Helper()
	dir := t.TempDir()
	dbPath = filepath.Join(dir, "db.sqlite")
	db, err := sqlite.Open(ctx, dbPath, ltx.Pos{})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	pos, err := db.Turn(ctx, &buf, func(tx sqlite.Tx) error {
		_, err := tx.ExecContext(ctx, "CREATE TABLE blobs (id INTEGER PRIMARY KEY, data BLOB NOT NULL)")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(100, uint64(targetBytes)))
	// Mix compressible text and pseudo-random bytes to mimic real production DBs.
	const rowSize = 4096
	rows := max(1, targetBytes/rowSize)
	const batch = 256
	for base := 0; base < rows; base += batch {
		limit := min(batch, rows-base)
		var b bytes.Buffer
		pos, err = db.Turn(ctx, &b, func(tx sqlite.Tx) error {
			for i := range limit {
				payload := make([]byte, rowSize-128)
				if (base+i)%3 == 0 {
					for k := range payload {
						payload[k] = byte(rng.IntN(256))
					}
				} else {
					copy(payload, bytes.Repeat([]byte(fmt.Sprintf("tenant-%d-record-payload-", (base+i)%100)), 200))
				}
				if _, err := tx.ExecContext(ctx, "INSERT INTO blobs VALUES(?,?)", base+i, payload); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if db.NeedsCheckpoint() {
			if err := db.Checkpoint(ctx, pos); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := db.Close(pos); err != nil {
		t.Fatal(err)
	}
	tracker, err := ltxlog.Open(dbPath, pos)
	if err != nil {
		t.Fatal(err)
	}
	rawFile, err := os.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawFile.Close()
	snapPath = filepath.Join(dir, "snapshot.ltx")
	sf, err := os.Create(snapPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := tracker.Snapshot(ctx, sf, rawFile, time.Now()); err != nil {
		sf.Close()
		t.Fatal(err)
	}
	if err := sf.Close(); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(snapPath)
	if err != nil {
		t.Fatal(err)
	}
	return snapPath, dbPath, fi.Size()
}

func simTransferMS(bytes int64, k int, rttMS, bwMiBs float64) float64 {
	// Aggregate throughput scales with k streams up to a modest link saturation curve.
	perStream := bwMiBs * (1 << 20)
	effStreams := float64(k) / (1.0 + 0.08*float64(k-1))
	return rttMS + (float64(bytes)/(perStream*effStreams))*1000.0
}

func TestExperiment2ParallelRangedRestore(t *testing.T) {
	ctx := context.Background()
	sizes := []int{1 << 20, 8 << 20}
	if os.Getenv("STORAGE_SIM_FULL") == "1" {
		sizes = append(sizes, 32<<20, 64<<20)
	}
	t.Logf("\n=== Experiment 2: Parallel Ranged Snapshot Restore (Standard LTX v3) ===")
	t.Logf("%-8s %10s %3s %10s %10s %7s %10s %10s %10s %10s",
		"db_MiB", "snap_MiB", "K", "seqCPUms", "parCPUms", "cpuSpd", "s3_seq_ms", "s3_par_ms", "r2_seq_ms", "r2_par_ms")

	for _, sz := range sizes {
		snapPath, _, snapBytes := buildSnapshotOfSize(t, ctx, sz)
		k := min(8, max(1, int(math.Ceil(float64(snapBytes)/(4<<20)))))
		chunkTarget := max(int64(1<<20), (snapBytes+int64(k)-1)/int64(k))
		hdr, trailer, chunks, err := indexSnapshotChunks(snapPath, chunkTarget)
		if err != nil {
			t.Fatalf("indexSnapshotChunks(%d): %v", sz, err)
		}

		// Sequential restore via production ltxlog.Restore.
		seqPath := filepath.Join(t.TempDir(), "seq.sqlite")
		t0 := time.Now()
		used := false
		err = ltxlog.Restore(ctx, seqPath, ltx.Pos{TXID: hdr.MaxTXID, PostApplyChecksum: trailer.PostApplyChecksum}, func() (io.ReadCloser, error) {
			if used {
				return nil, io.EOF
			}
			used = true
			return os.Open(snapPath)
		})
		seqMS := float64(time.Since(t0).Microseconds()) / 1000.0
		if err != nil {
			t.Fatalf("sequential restore(%d): %v", sz, err)
		}

		// Parallel ranged restore.
		parPath := filepath.Join(t.TempDir(), "par.sqlite")
		t1 := time.Now()
		if err := parallelRangedRestore(snapPath, parPath, hdr, trailer, chunks); err != nil {
			t.Fatalf("parallel restore(%d): %v", sz, err)
		}
		parMS := float64(time.Since(t1).Microseconds()) / 1000.0

		if sha256File(t, seqPath) != sha256File(t, parPath) {
			t.Fatalf("restored DB SHA-256 mismatch for size %d", sz)
		}

		s3Seq := simTransferMS(snapBytes, 1, 25, 60)
		s3Par := simTransferMS(snapBytes, len(chunks), 25, 60)
		r2Seq := simTransferMS(snapBytes, 1, 85, 40)
		r2Par := simTransferMS(snapBytes, len(chunks), 85, 40)
		t.Logf("%-8d %10.2f %3d %10.2f %10.2f %6.2fx %10.1f %10.1f %10.1f %10.1f",
			sz>>20, float64(snapBytes)/(1<<20), len(chunks), seqMS, parMS, seqMS/max(parMS, 0.01),
			s3Seq, s3Par, r2Seq, r2Par)
	}
}
