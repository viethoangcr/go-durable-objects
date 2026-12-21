package durable

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

var _ actor.BlobStore = (*Publisher)(nil)

// ActorGeneration reads the current durable generation ID for key from the
// actor manifest. Returns actor.ErrNotFound if the actor has not been created.
func (p *Publisher) ActorGeneration(ctx context.Context, key actor.Key) (string, error) {
	ak, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return "", actor.ErrInvalid
	}
	m, _, err := p.read(ctx, ak)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "", actor.ErrNotFound
		}
		return "", err
	}
	if m.Deleted || m.Generation == (store.ID{}) {
		return "", actor.ErrNotFound
	}
	return m.Generation.String(), nil
}

// PutBlob uploads a content-addressed sidecar blob under
// blobs/<nsHash>/<b64ID>/<generation>/<sha256>. Repeated uploads of identical
// bytes return the same BlobRef cleanly without overwriting.
func (p *Publisher) PutBlob(ctx context.Context, key actor.Key, generation string, body io.ReadSeeker, size int64, contentType string) (actor.BlobRef, error) {
	ak, genID, err := p.parseBlobTarget(key, generation)
	if err != nil {
		return actor.BlobRef{}, err
	}
	if size < 0 || size > store.MaxBlobBytes {
		return actor.BlobRef{}, errors.New("blob size out of bounds")
	}
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return actor.BlobRef{}, err
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(body, size+1))
	if err != nil {
		return actor.BlobRef{}, err
	}
	if n != size {
		return actor.BlobRef{}, fmt.Errorf("blob size mismatch: read %d, want %d", n, size)
	}
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return actor.BlobRef{}, err
	}
	hexSum := hex.EncodeToString(h.Sum(nil))
	blobKey := ak.Blob(genID, hexSum)
	ctx = telemetry.WithPurpose(ctx, "blob_put")
	if putter, ok := p.data.(interface {
		PutBlob(context.Context, string, io.ReadSeeker, int64) (bool, error)
	}); ok {
		if _, err := putter.PutBlob(ctx, blobKey, body, size); err != nil {
			return actor.BlobRef{}, err
		}
	} else {
		if size > store.MaxBatchBytes {
			return actor.BlobRef{}, errors.New("store lacks streaming blob support")
		}
		buf, err := io.ReadAll(io.LimitReader(body, size))
		if err != nil {
			return actor.BlobRef{}, err
		}
		if _, _, err := p.data.PutIfAbsent(ctx, blobKey, buf); err != nil {
			return actor.BlobRef{}, err
		}
	}
	return actor.BlobRef{
		Generation:  genID.String(),
		SHA256:      hexSum,
		Size:        size,
		ContentType: contentType,
	}, nil
}

// PutBlobReader streams r into a private temporary file bounded by
// store.MaxBlobBytes and uploads it as a content-addressed sidecar blob.
func (p *Publisher) PutBlobReader(ctx context.Context, key actor.Key, generation string, r io.Reader, contentType string) (actor.BlobRef, error) {
	if _, _, err := p.parseBlobTarget(key, generation); err != nil {
		return actor.BlobRef{}, err
	}
	tmp, err := os.CreateTemp("", "godo-blob-*")
	if err != nil {
		return actor.BlobRef{}, err
	}
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
	}()
	n, err := io.Copy(tmp, io.LimitReader(r, store.MaxBlobBytes+1))
	if err != nil {
		return actor.BlobRef{}, err
	}
	if n > store.MaxBlobBytes {
		return actor.BlobRef{}, errors.New("blob exceeds max size")
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return actor.BlobRef{}, err
	}
	return p.PutBlob(ctx, key, generation, tmp, n, contentType)
}

// OpenBlob opens a streaming reader for ref and verifies its SHA-256 digest and
// expected size before returning io.EOF.
func (p *Publisher) OpenBlob(ctx context.Context, key actor.Key, ref actor.BlobRef) (io.ReadCloser, error) {
	ak, genID, err := p.parseBlobTarget(key, ref.Generation)
	if err != nil {
		return nil, err
	}
	blobKey := ak.Blob(genID, ref.SHA256)
	if _, ok := store.ParseBlobKey(blobKey); !ok {
		return nil, errors.New("invalid blob digest")
	}
	ctx = telemetry.WithPurpose(ctx, "blob_get")
	var rc io.ReadCloser
	if opener, ok := p.data.(interface {
		Open(context.Context, string) (io.ReadCloser, string, error)
	}); ok {
		rc, _, err = opener.Open(ctx, blobKey)
	} else {
		var body []byte
		body, _, err = p.data.Get(ctx, blobKey)
		if err == nil {
			rc = io.NopCloser(bytes.NewReader(body))
		}
	}
	if err != nil {
		return nil, err
	}
	return &verifyingBlobReader{
		rc:       rc,
		h:        sha256.New(),
		wantHash: ref.SHA256,
		wantSize: ref.Size,
	}, nil
}

// CollectBlobs removes retired-generation and unreferenced sidecar blobs for
// key safely. When PITR is enabled, blobs are retained until outside the
// 7-day recovery window (plus clock error). Otherwise, orphanGrace protects
// in-flight two-phase uploads before their SQLite metadata commit.
func (p *Publisher) CollectBlobs(ctx context.Context, key actor.Key, referenced map[string]bool, orphanGrace time.Duration, now time.Time) (int, error) {
	st, ok := p.data.(collector)
	if !ok {
		return 0, errors.New("store lacks immutable collection support")
	}
	ak, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return 0, actor.ErrInvalid
	}
	if orphanGrace <= 0 {
		orphanGrace = time.Hour
	}
	if now.IsZero() {
		now = time.Now()
	}
	m, _, err := p.read(ctx, ak)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return 0, err
	}
	cutoff := now.Add(-orphanGrace)
	if p.enablePITR {
		cutoff = p.recoveryCutoff(now)
	}
	deleted := 0
	walkErr := st.Walk(ctx, ak.ActorBlobPrefix(), func(item store.ObjectMeta) error {
		bk, valid := store.ParseBlobKey(item.Key)
		if !valid {
			return nil
		}
		retired := m.Generation == (store.ID{}) || bk.Generation != m.Generation || m.Deleted
		unreferenced := bk.Generation == m.Generation && !referenced[hex.EncodeToString(bk.SHA256[:])]
		if (retired || unreferenced) && !item.LastModified.After(cutoff) {
			if err := st.DeleteImmutable(ctx, item.Key); err != nil {
				return err
			}
			deleted++
		}
		return nil
	})
	return deleted, walkErr
}

func (p *Publisher) parseBlobTarget(key actor.Key, generation string) (store.ActorKey, store.ID, error) {
	ak, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return store.ActorKey{}, store.ID{}, actor.ErrInvalid
	}
	var genID store.ID
	if err := genID.UnmarshalText([]byte(generation)); err != nil || genID == (store.ID{}) {
		return store.ActorKey{}, store.ID{}, errors.New("invalid blob generation")
	}
	return ak, genID, nil
}

type verifyingBlobReader struct {
	rc       io.ReadCloser
	h        hash.Hash
	gotSize  int64
	wantHash string
	wantSize int64
}

func (vr *verifyingBlobReader) Read(p []byte) (int, error) {
	n, err := vr.rc.Read(p)
	if n > 0 {
		vr.gotSize += int64(n)
		_, _ = vr.h.Write(p[:n])
	}
	if errors.Is(err, io.EOF) {
		if vr.wantSize > 0 && vr.gotSize != vr.wantSize {
			return n, fmt.Errorf("blob size mismatch: got %d, want %d", vr.gotSize, vr.wantSize)
		}
		if got := hex.EncodeToString(vr.h.Sum(nil)); got != vr.wantHash {
			return n, fmt.Errorf("blob digest mismatch: got %s, want %s", got, vr.wantHash)
		}
	}
	return n, err
}

func (vr *verifyingBlobReader) Close() error { return vr.rc.Close() }
