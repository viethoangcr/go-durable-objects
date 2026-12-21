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

// BlobRef identifies an immutable content-addressed sidecar blob. Durable
// refs carry their generation and upload epoch; volatile refs have no epoch.
type BlobRef struct {
	Generation  string `json:"generation"`
	Epoch       uint64 `json:"epoch,omitempty"`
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
// When buildPayload is nil, ref is JSON-encoded as the request payload. If
// commit fails after upload, retry [CommitBlob] with the returned ref and the
// original key and payload builder, rather than uploading again.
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
	if _, err := m.blobCommitMethod(ctx, key, method, idempotencyKey); err != nil {
		return nil, BlobRef{}, err
	}
	ref, err := blobs.PutBlobReader(ctx, key, generation, r, contentType)
	if err != nil {
		return nil, BlobRef{}, err
	}
	if ref.Generation != generation {
		return nil, ref, ErrMoved
	}
	resp, err := CommitBlob(ctx, m, key, method, idempotencyKey, ref, buildPayload)
	return resp, ref, err
}

func (m *Manager) blobCommitMethod(ctx context.Context, key Key, method, idempotencyKey string) (Method, error) {
	if err := m.validateKey(ctx, key); err != nil {
		return Method{}, err
	}
	if method == "" || idempotencyKey == "" {
		return Method{}, ErrInvalid
	}
	def := m.registry[key.Namespace].Methods[method]
	if def.Handle == nil {
		return Method{}, ErrNotFound
	}
	if def.ReadOnly {
		return Method{}, ErrInvalid
	}
	def.RequireDurable = true
	return def, nil
}

// CommitBlob invokes a write method only in ref's generation. Retry an
// ambiguous result with the same idempotency key and exact payload bytes.
func CommitBlob(ctx context.Context, m *Manager, key Key, method, idempotencyKey string, ref BlobRef, buildPayload func(BlobRef) ([]byte, error)) (*Response, error) {
	if m == nil {
		return nil, ErrInvalid
	}
	def, err := m.blobCommitMethod(ctx, key, method, idempotencyKey)
	if err != nil {
		return nil, err
	}
	var generation store.ID
	if ref.Generation != "" && (generation.UnmarshalText([]byte(ref.Generation)) != nil || generation == (store.ID{})) {
		return nil, ErrInvalid
	}
	if (ref.Generation == "") != (ref.Epoch == 0) || ref.Size < 0 || ref.Size > store.MaxBlobBytes || !store.ValidBlobDigest(ref.SHA256) {
		return nil, ErrInvalid
	}
	var payload []byte
	if buildPayload != nil {
		payload, err = buildPayload(ref)
		if err != nil {
			return nil, err
		}
	} else {
		payload, err = json.Marshal(ref)
		if err != nil {
			return nil, err
		}
	}
	req := &Request{
		Namespace:      key.Namespace,
		ActorId:        key.ID,
		Method:         method,
		IdempotencyKey: idempotencyKey,
		Payload:        payload,
	}
	return m.runCall(key, req, &call{ctx: ctx, req: req, method: def, generation: &generation}, 0)
}

// StreamBlob executes a fenced read-only actor request to obtain a committed
// BlobRef, then streams the sidecar blob in chunks of chunkSize (default
// DefaultBlobChunkSize) without holding SQLite locks or exceeding unary/stream
// payload caps. When parseRef is nil, the response payload is decoded as JSON.
// The callback must consume each chunk before returning; discard any partial
// output if the stream fails verification or otherwise returns an error.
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
	chunkSize = min(chunkSize, store.MaxBlobBytes)
	key := Key{Namespace: req.GetNamespace(), ID: req.GetActorId()}
	if err := m.validateKey(ctx, key); err != nil {
		return err
	}
	method := m.registry[key.Namespace].Methods[req.GetMethod()]
	if method.Handle == nil {
		return ErrNotFound
	}
	if !method.ReadOnly {
		return ErrInvalid
	}
	method.RequireDurable = true
	resp, err := m.invoke(ctx, key, req, method, 0, nil)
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
	rc, err := blobs.OpenBlob(ctx, key, ref)
	if err != nil {
		return err
	}
	defer rc.Close()

	buf := make([]byte, chunkSize)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := rc.Read(buf)
		if readErr != nil && readErr != io.EOF {
			return readErr
		}
		if n > 0 {
			if err := onChunk(buf[:n]); err != nil {
				return err
			}
		}
		if readErr == io.EOF {
			return nil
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
	if ref.Size < 0 || ref.Size > store.MaxBlobBytes || !store.ValidBlobDigest(ref.SHA256) {
		return nil, ErrInvalid
	}
	bk := volatileBlobKey(key, ref.Generation, ref.SHA256)
	v.mu.Lock()
	data, ok := v.data[bk]
	v.mu.Unlock()
	if !ok {
		return nil, store.ErrNotFound
	}
	return store.VerifyBlob(io.NopCloser(bytes.NewReader(data)), ref.Size, ref.SHA256), nil
}
