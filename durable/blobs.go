package durable

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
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
// blobs/<nsHash>/<b64ID>/<generation>/<epoch>-<sha256>. Repeated uploads of
// identical bytes in the same epoch reuse the verified object.
func (p *Publisher) PutBlob(ctx context.Context, key actor.Key, generation string, body io.ReadSeeker, size int64, contentType string) (actor.BlobRef, error) {
	ak, genID, err := p.parseBlobTarget(key, generation)
	if err != nil {
		return actor.BlobRef{}, err
	}
	if size < 0 || size > store.MaxBlobBytes {
		return actor.BlobRef{}, errors.New("blob size out of bounds")
	}
	m, _, err := p.read(ctx, ak)
	if err != nil {
		return actor.BlobRef{}, err
	}
	if m.Deleted || m.Generation != genID {
		return actor.BlobRef{}, actor.ErrMoved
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
	ref := actor.BlobRef{Generation: genID.String(), Epoch: m.Epoch, SHA256: hexSum, Size: size, ContentType: contentType}
	blobKey := ak.Blob(genID, ref.Epoch, hexSum)
	ctx = telemetry.WithPurpose(ctx, "blob_put")
	var applied bool
	if putter, ok := p.data.(interface {
		PutBlob(context.Context, string, io.ReadSeeker, int64) (bool, error)
	}); ok {
		applied, err = putter.PutBlob(ctx, blobKey, body, size)
	} else {
		if size > store.MaxBatchBytes {
			return actor.BlobRef{}, errors.New("store lacks streaming blob support")
		}
		buf, readErr := io.ReadAll(io.LimitReader(body, size+1))
		if readErr != nil {
			return actor.BlobRef{}, readErr
		}
		if int64(len(buf)) != size {
			return actor.BlobRef{}, errors.New("blob size changed before upload")
		}
		_, applied, err = p.data.PutIfAbsent(ctx, blobKey, buf)
	}
	if err != nil {
		return actor.BlobRef{}, err
	}
	if !applied {
		// A conditional conflict can also mean a concurrent deletion, not a
		// successful competing upload. Prove the existing bytes before reuse.
		body, err := p.OpenBlob(ctx, key, ref)
		if err != nil {
			return actor.BlobRef{}, err
		}
		_, err = io.Copy(io.Discard, body)
		if err := errors.Join(err, body.Close()); err != nil {
			return actor.BlobRef{}, err
		}
	}
	return ref, nil
}

// PutBlobReader streams r into a private temporary file bounded by
// store.MaxBlobBytes and uploads it as a content-addressed sidecar blob.
func (p *Publisher) PutBlobReader(ctx context.Context, key actor.Key, generation string, r io.Reader, contentType string) (actor.BlobRef, error) {
	if err := ctx.Err(); err != nil {
		return actor.BlobRef{}, err
	}
	if _, _, err := p.parseBlobTarget(key, generation); err != nil {
		return actor.BlobRef{}, err
	}
	if !p.blobSpool.reserve(store.MaxBlobBytes + 1) {
		return actor.BlobRef{}, actor.ErrOverloaded
	}
	defer p.blobSpool.release(store.MaxBlobBytes + 1)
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
	if ref.Epoch == 0 || ref.Size < 0 || ref.Size > store.MaxBlobBytes || !store.ValidBlobDigest(ref.SHA256) {
		return nil, actor.ErrInvalid
	}
	blobKey := ak.Blob(genID, ref.Epoch, ref.SHA256)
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
	return store.VerifyBlob(rc, ref.Size, ref.SHA256), nil
}

// CollectRetiredBlobs runs retention for one actor. It retains all blobs of
// the active generation and records when a generation is first observed as
// retired. It deletes retired blobs only after the recovery window has elapsed.
func (p *Publisher) CollectRetiredBlobs(ctx context.Context, key actor.Key) (int, error) {
	ak, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return 0, actor.ErrInvalid
	}
	return p.collectRetiredBlobs(ctx, ak.ActorBlobPrefix(), time.Now())
}

func (p *Publisher) collectRetiredBlobs(ctx context.Context, prefix string, now time.Time) (int, error) {
	st, ok := p.data.(collector)
	if !ok {
		return 0, errors.New("store lacks immutable collection support")
	}
	var current store.ActorKey
	var m manifest
	var generation store.ID
	var aged bool
	deleted := 0
	err := st.Walk(ctx, prefix, func(item store.ObjectMeta) error {
		bk, valid := store.ParseBlobKey(item.Key)
		if !valid {
			return nil
		}
		if bk.Actor != current {
			var err error
			m, _, err = p.read(ctx, bk.Actor)
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				return err
			}
			current, generation = bk.Actor, store.ID{}
		}
		// A later generation discovered during LIST has a newer epoch. No
		// active-generation hash can be proven unreachable from SQLite history.
		if bk.Epoch >= m.Epoch || bk.Generation == m.Generation && !m.Deleted {
			return nil
		}
		if bk.Generation != generation {
			var err error
			aged, err = p.blobRetirementElapsed(ctx, bk.Actor.BlobPrefix(bk.Generation)+".retired", now)
			if err != nil {
				return err
			}
			generation = bk.Generation
		}
		if aged {
			if err := st.DeleteImmutable(ctx, item.Key); err != nil {
				return err
			}
			deleted++
		}
		return nil
	})
	return deleted, err
}

func (p *Publisher) blobRetirementElapsed(ctx context.Context, marker string, now time.Time) (bool, error) {
	body, _, err := p.data.Get(ctx, marker)
	if errors.Is(err, store.ErrNotFound) {
		// A long LIST may discover retirement well after the sweep started.
		observed := time.Now()
		_, _, err := store.PutIfSettled(ctx, p.data, marker, []byte(observed.UTC().Format(time.RFC3339Nano)), "")
		return false, err
	}
	if err != nil {
		return false, err
	}
	marked, err := time.Parse(time.RFC3339Nano, string(body))
	if err != nil || marked.IsZero() {
		return false, errors.New("invalid blob retirement marker")
	}
	return !marked.After(p.recoveryCutoff(now)), nil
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
