package actor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestBlobSidecarWriteAndStreamBeyondDefaultMaxBytes(t *testing.T) {
	reg := Registry{
		"docs": {
			Migrations: []string{"CREATE TABLE blobs(id TEXT PRIMARY KEY, ref TEXT NOT NULL)"},
			Methods: map[string]Method{
				"put_ref": {
					Handle: func(ctx context.Context, turn *Turn, req *Request) (*Response, error) {
						_, err := turn.SQL.ExecContext(ctx, "INSERT OR REPLACE INTO blobs(id, ref) VALUES('latest', ?)", string(req.Payload))
						return &Response{Payload: req.Payload}, err
					},
				},
				"get_ref": {
					ReadOnly: true,
					Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
						var ref string
						err := turn.SQL.QueryRowContext(ctx, "SELECT ref FROM blobs WHERE id='latest'").Scan(&ref)
						return &Response{Payload: []byte(ref)}, err
					},
				},
				"gen": {
					ReadOnly: true,
					Handle: func(_ context.Context, turn *Turn, _ *Request) (*Response, error) {
						return &Response{Payload: []byte(turn.Generation())}, nil
					},
				},
			},
		},
	}

	m := manager(t, reg, NewVolatile(8<<20), Options{})
	defer m.Close()

	// Confirm Turn.Generation() is empty in volatile mode.
	genResp, err := m.Invoke(t.Context(), &Request{Namespace: "docs", ActorId: "d1", Method: "gen"})
	if err != nil || string(genResp.GetPayload()) != "" {
		t.Fatalf("volatile Turn.Generation() = %q, %v", genResp.GetPayload(), err)
	}

	// Upload an 18 MiB blob (> DefaultMaxBytes = 8 MiB and > MaxBatchBytes = 16 MiB).
	const size = 18 << 20
	payload := bytes.Repeat([]byte("0123456789abcdef"), size/16)
	blobs := NewVolatileBlobStore(32 << 20)
	key := Key{Namespace: "docs", ID: "d1"}

	resp, ref, err := WriteBlobAndCommit(t.Context(), m, blobs, key, "", "put_ref", "k1", "application/octet-stream", bytes.NewReader(payload), nil)
	if err != nil {
		t.Fatalf("WriteBlobAndCommit: %v", err)
	}
	if ref.Size != size || len(ref.SHA256) != 64 {
		t.Fatalf("unexpected BlobRef: %+v", ref)
	}
	var committed BlobRef
	if err := json.Unmarshal(resp.GetPayload(), &committed); err != nil || committed.SHA256 != ref.SHA256 {
		t.Fatalf("committed ref mismatch: %v %+v", err, committed)
	}

	// Stream back in 64 KiB chunks beyond unary and event-frame limits.
	var got bytes.Buffer
	chunks := 0
	err = StreamBlob(t.Context(), m, blobs, &Request{Namespace: "docs", ActorId: "d1", Method: "get_ref"}, nil, DefaultBlobChunkSize, func(chunk []byte) error {
		chunks++
		_, werr := got.Write(chunk)
		return werr
	})
	if err != nil {
		t.Fatalf("StreamBlob: %v", err)
	}
	if got.Len() != size || chunks < 200 || !bytes.Equal(got.Bytes(), payload) {
		t.Fatalf("streamed mismatch: len=%d chunks=%d", got.Len(), chunks)
	}
	write := &Request{Namespace: "docs", ActorId: "d1", Method: "put_ref", IdempotencyKey: "blocked", Payload: []byte("not a ref")}
	if err := StreamBlob(t.Context(), m, blobs, write, nil, 0, func([]byte) error { return nil }); !errors.Is(err, ErrInvalid) {
		t.Fatalf("StreamBlob write = %v, want invalid request", err)
	}
	after, err := m.Invoke(t.Context(), &Request{Namespace: "docs", ActorId: "d1", Method: "get_ref"})
	if err != nil || !bytes.Equal(after.GetPayload(), resp.GetPayload()) {
		t.Fatalf("StreamBlob ran the write handler: %v, %v", after, err)
	}

	// Verify tamper detection on OpenBlob.
	badRef := ref
	badRef.SHA256 = strings.Repeat("0", 64)
	if _, err := blobs.OpenBlob(t.Context(), key, badRef); err == nil {
		t.Fatal("expected missing/mismatched ref to fail OpenBlob")
	}
	rc, err := blobs.OpenBlob(t.Context(), key, ref)
	if err != nil {
		t.Fatal(err)
	}
	// Verify valid ref reads cleanly to EOF.
	if _, err := io.Copy(io.Discard, rc); err != nil {
		t.Fatalf("OpenBlob valid read failed: %v", err)
	}
	_ = rc.Close()
	badRef = ref
	badRef.Size = 0
	rc, err = blobs.OpenBlob(t.Context(), key, badRef)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := io.Copy(io.Discard, rc); err == nil || n != 0 {
		t.Fatalf("nonempty blob with zero size delivered %d bytes, %v", n, err)
	}
	_ = rc.Close()
	badRef.Size = -1
	if _, err := blobs.OpenBlob(t.Context(), key, badRef); !errors.Is(err, ErrInvalid) {
		t.Fatalf("negative blob size = %v", err)
	}

	// Verify budget enforcement.
	tiny := NewVolatileBlobStore(10)
	if _, err := tiny.PutBlobReader(t.Context(), key, "gen-1", strings.NewReader("01234567890"), ""); err == nil {
		t.Fatal("expected oversized blob to return ErrOverloaded")
	}
}
