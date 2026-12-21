package actor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// DefaultBlobChunkSize is the default streaming read chunk size (64 KiB) used
// by [StreamBlob] when callers pass a non-positive chunk size.
const DefaultBlobChunkSize = 64 << 10

// BlobRef identifies an immutable content-addressed sidecar blob associated
// with one actor generation. Store only BlobRef metadata inside SQLite turns.
type BlobRef struct {
	Generation  string `json:"generation"`
	SHA256      string `json:"sha256"`
	Size        int64  `json:"size"`
	ContentType string `json:"content_type,omitempty"`
}

// BlobStore stores and streams immutable actor-scoped sidecar blobs outside
// SQLite turns and LTX capture buffers.
type BlobStore interface {
	PutBlob(ctx context.Context, key Key, generation string, body io.ReadSeeker, size int64, contentType string) (BlobRef, error)
	PutBlobReader(ctx context.Context, key Key, generation string, r io.Reader, contentType string) (BlobRef, error)
	OpenBlob(ctx context.Context, key Key, ref BlobRef) (io.ReadCloser, error)
}

// WriteBlobAndCommit implements the two-phase outside-turn sidecar upload
// pattern: it streams r into blobs outside any SQLite transaction, then commits
// the small BlobRef metadata payload inside a normal idempotent actor turn.
// When buildPayload is nil, ref is JSON-encoded as the request payload.
func WriteBlobAndCommit(
	ctx context.Context,
	m *Manager,
	blobs BlobStore,
	key Key,
	generation, method, idempotencyKey, contentType string,
	r io.Reader,
	buildPayload func(BlobRef) ([]byte, error),
) (*Response, BlobRef, error) {
	if m == nil || blobs == nil {
		return nil, BlobRef{}, errors.New("manager and blob store are required")
	}
	ref, err := blobs.PutBlobReader(ctx, key, generation, r, contentType)
	if err != nil {
		return nil, BlobRef{}, err
	}
	var payload []byte
	if buildPayload != nil {
		payload, err = buildPayload(ref)
		if err != nil {
			return nil, ref, err
		}
	} else {
		payload, err = json.Marshal(ref)
		if err != nil {
			return nil, ref, err
		}
	}
	resp, err := m.Invoke(ctx, &Request{
		Namespace:      key.Namespace,
		ActorId:        key.ID,
		Method:         method,
		IdempotencyKey: idempotencyKey,
		Payload:        payload,
	})
	if err != nil {
		return nil, ref, err
	}
	return resp, ref, nil
}

// StreamBlob executes a fenced read-only actor request to obtain a committed
// BlobRef, then streams the sidecar blob in chunks of chunkSize (default
// DefaultBlobChunkSize) without holding SQLite locks or exceeding unary/stream
// payload caps. When parseRef is nil, the response payload is decoded as JSON.
func StreamBlob(
	ctx context.Context,
	m *Manager,
	blobs BlobStore,
	req *Request,
	parseRef func([]byte) (BlobRef, error),
	chunkSize int,
	onChunk func([]byte) error,
) error {
	if m == nil || blobs == nil || req == nil || onChunk == nil {
		return errors.New("manager, blob store, request, and onChunk are required")
	}
	if chunkSize <= 0 {
		chunkSize = DefaultBlobChunkSize
	}
	resp, err := m.Invoke(ctx, req)
	if err != nil {
		return err
	}
	var ref BlobRef
	if parseRef != nil {
		ref, err = parseRef(resp.GetPayload())
	} else {
		err = json.Unmarshal(resp.GetPayload(), &ref)
	}
	if err != nil {
		return fmt.Errorf("decode blob ref: %w", err)
	}
	rc, err := blobs.OpenBlob(ctx, Key{Namespace: req.GetNamespace(), ID: req.GetActorId()}, ref)
	if err != nil {
		return err
	}
	defer rc.Close()

	buf := make([]byte, chunkSize)
	for {
		n, readErr := rc.Read(buf)
		if n > 0 {
			if err := onChunk(buf[:n]); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

type volatileBlobStore struct {
	mu       sync.Mutex
	maxBytes int64
	used     int64
	data     map[string][]byte
}

// NewVolatileBlobStore returns a bounded in-memory BlobStore with SHA-256
// content addressing, deduplication, and read integrity verification for local
// development and tests.
func NewVolatileBlobStore(maxBytes int64) BlobStore {
	return &volatileBlobStore{
		maxBytes: maxBytes,
		data:     make(map[string][]byte),
	}
}

func volatileBlobKey(key Key, generation, sumHex string) string {
	return key.Namespace + "\x00" + key.ID + "\x00" + generation + "\x00" + sumHex
}

func (v *volatileBlobStore) PutBlob(ctx context.Context, key Key, generation string, body io.ReadSeeker, size int64, contentType string) (BlobRef, error) {
	if err := ctx.Err(); err != nil {
		return BlobRef{}, err
	}
	if key.Namespace == "" || key.ID == "" || size < 0 || size > store.MaxBlobBytes {
		return BlobRef{}, errors.New("invalid blob parameters")
	}
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return BlobRef{}, err
	}
	data, err := io.ReadAll(io.LimitReader(body, size+1))
	if err != nil {
		return BlobRef{}, err
	}
	if int64(len(data)) != size {
		return BlobRef{}, fmt.Errorf("blob size mismatch: read %d, want %d", len(data), size)
	}
	return v.storeBytes(key, generation, data, contentType)
}

func (v *volatileBlobStore) PutBlobReader(ctx context.Context, key Key, generation string, r io.Reader, contentType string) (BlobRef, error) {
	if err := ctx.Err(); err != nil {
		return BlobRef{}, err
	}
	if key.Namespace == "" || key.ID == "" {
		return BlobRef{}, errors.New("invalid blob key")
	}
	data, err := io.ReadAll(io.LimitReader(r, store.MaxBlobBytes+1))
	if err != nil {
		return BlobRef{}, err
	}
	if int64(len(data)) > store.MaxBlobBytes {
		return BlobRef{}, errors.New("blob exceeds max size")
	}
	return v.storeBytes(key, generation, data, contentType)
}

func (v *volatileBlobStore) storeBytes(key Key, generation string, data []byte, contentType string) (BlobRef, error) {
	sum := sha256.Sum256(data)
	hexSum := hex.EncodeToString(sum[:])
	bk := volatileBlobKey(key, generation, hexSum)
	v.mu.Lock()
	defer v.mu.Unlock()
	if _, exists := v.data[bk]; !exists {
		if v.maxBytes > 0 && v.used+int64(len(data)) > v.maxBytes {
			return BlobRef{}, ErrOverloaded
		}
		v.data[bk] = data
		v.used += int64(len(data))
	}
	return BlobRef{
		Generation:  generation,
		SHA256:      hexSum,
		Size:        int64(len(data)),
		ContentType: contentType,
	}, nil
}

func (v *volatileBlobStore) OpenBlob(ctx context.Context, key Key, ref BlobRef) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	bk := volatileBlobKey(key, ref.Generation, ref.SHA256)
	v.mu.Lock()
	data, ok := v.data[bk]
	v.mu.Unlock()
	if !ok {
		return nil, store.ErrNotFound
	}
	return &verifyReader{
		rc:       io.NopCloser(bytes.NewReader(data)),
		h:        sha256.New(),
		wantHash: ref.SHA256,
		wantSize: ref.Size,
	}, nil
}

type verifyReader struct {
	rc io.ReadCloser
	h  interface {
		Write([]byte) (int, error)
		Sum([]byte) []byte
	}
	gotSize  int64
	wantHash string
	wantSize int64
}

func (vr *verifyReader) Read(p []byte) (int, error) {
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

func (vr *verifyReader) Close() error { return vr.rc.Close() }
