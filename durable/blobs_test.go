package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

type agingStore struct {
	storetest.Streaming
	mu  sync.Mutex
	age map[string]time.Time
}

func newAgingStore() *agingStore {
	return &agingStore{
		Streaming: storetest.Streaming{Memory: storetest.New(time.Now)},
		age:       make(map[string]time.Time),
	}
}

func (s *agingStore) setMod(key string, mod time.Time) {
	s.mu.Lock()
	s.age[key] = mod
	s.mu.Unlock()
}

func (s *agingStore) Walk(ctx context.Context, prefix string, visit func(store.ObjectMeta) error) error {
	return s.Memory.Walk(ctx, prefix, func(meta store.ObjectMeta) error {
		s.mu.Lock()
		if mod, ok := s.age[meta.Key]; ok {
			meta.LastModified = mod
		}
		s.mu.Unlock()
		return visit(meta)
	})
}

func TestDurableBlobSidecarUploadStreamAndGC(t *testing.T) {
	data := newAgingStore()
	control := storetest.New(time.Now)
	pub, err := start(t.Context(), data, control, "v1/", 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	reg := actor.Registry{
		"docs": {
			Migrations: []string{"CREATE TABLE blobs(id TEXT PRIMARY KEY, ref TEXT NOT NULL)"},
			Methods: map[string]actor.Method{
				"put_ref": {
					Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
						_, err := turn.SQL.ExecContext(ctx, "INSERT OR REPLACE INTO blobs(id, ref) VALUES('latest', ?)", string(req.Payload))
						return &actor.Response{Payload: req.Payload}, err
					},
				},
				"get_ref": {
					ReadOnly: true,
					Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
						var ref string
						err := turn.SQL.QueryRowContext(ctx, "SELECT ref FROM blobs WHERE id='latest'").Scan(&ref)
						return &actor.Response{Payload: []byte(ref)}, err
					},
				},
			},
		},
	}

	mgr, err := actor.NewManager(reg, pub, actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	key := actor.Key{Namespace: "docs", ID: "big-doc"}
	// Seed actor generation with an initial write.
	seed, _ := json.Marshal(actor.BlobRef{})
	if _, err := mgr.Invoke(t.Context(), &actor.Request{Namespace: "docs", ActorId: "big-doc", Method: "put_ref", IdempotencyKey: "seed", Payload: seed}); err != nil {
		t.Fatal(err)
	}
	gen, err := pub.ActorGeneration(t.Context(), key)
	if err != nil || gen == "" {
		t.Fatalf("ActorGeneration = (%q, %v)", gen, err)
	}

	// Upload an 18 MiB sidecar (> DefaultMaxBytes = 8 MiB and > MaxBatchBytes = 16 MiB).
	const size = 18 << 20
	payload := bytes.Repeat([]byte("godo-sidecar-123"), size/16)
	_, ref, err := actor.WriteBlobAndCommit(t.Context(), mgr, pub, key, gen, "put_ref", "k-big", "application/octet-stream", bytes.NewReader(payload), nil)
	if err != nil {
		t.Fatalf("WriteBlobAndCommit 18MiB: %v", err)
	}
	// Duplicate content-addressed upload succeeds cleanly.
	ref2, err := pub.PutBlob(t.Context(), key, gen, bytes.NewReader(payload), int64(len(payload)), "application/octet-stream")
	if err != nil || ref2.SHA256 != ref.SHA256 {
		t.Fatalf("duplicate PutBlob = (%+v, %v)", ref2, err)
	}

	// Stream back via fenced StreamBlob.
	var streamed bytes.Buffer
	if err := actor.StreamBlob(t.Context(), mgr, pub, &actor.Request{Namespace: "docs", ActorId: "big-doc", Method: "get_ref"}, nil, actor.DefaultBlobChunkSize, func(chunk []byte) error {
		_, werr := streamed.Write(chunk)
		return werr
	}); err != nil {
		t.Fatalf("StreamBlob 18MiB: %v", err)
	}
	if !bytes.Equal(streamed.Bytes(), payload) {
		t.Fatalf("streamed bytes mismatch: got %d bytes", streamed.Len())
	}

	// Tamper detection on OpenBlob.
	ak, _ := store.NewActorKey("v1/", key.Namespace, key.ID)
	var genID store.ID
	_ = genID.UnmarshalText([]byte(gen))
	smallRef, err := pub.PutBlob(t.Context(), key, gen, strings.NewReader("hello"), 5, "text/plain")
	if err != nil {
		t.Fatal(err)
	}
	_, ver, err := data.Get(t.Context(), ak.Blob(genID, smallRef.SHA256))
	if err != nil {
		t.Fatal(err)
	}
	if _, applied, err := data.PutIfMatch(t.Context(), ak.Blob(genID, smallRef.SHA256), []byte("HELLO"), ver); err != nil || !applied {
		t.Fatalf("tamper setup failed: applied=%v err=%v", applied, err)
	}
	rc, err := pub.OpenBlob(t.Context(), key, smallRef)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(rc); err == nil {
		t.Fatal("expected tamper error from OpenBlob")
	}
	_ = rc.Close()

	// GC test: orphan grace window (non-PITR).
	orphanRef, err := pub.PutBlob(t.Context(), key, gen, strings.NewReader("orphan"), 6, "text/plain")
	if err != nil {
		t.Fatal(err)
	}
	oldGen := store.NewID()
	oldRef, err := pub.PutBlob(t.Context(), key, oldGen.String(), strings.NewReader("retired"), 7, "text/plain")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	referenced := map[string]bool{ref.SHA256: true}

	// Fresh orphan & retired blob are protected inside orphanGrace.
	data.setMod(ak.Blob(genID, orphanRef.SHA256), now.Add(-10*time.Minute))
	data.setMod(ak.Blob(oldGen, oldRef.SHA256), now.Add(-10*time.Minute))
	if deleted, err := pub.CollectBlobs(t.Context(), key, referenced, time.Hour, now); err != nil || deleted != 0 {
		t.Fatalf("fresh orphan GC: deleted=%d err=%v, want 0", deleted, err)
	}

	// Aged orphan & retired blob are reclaimed; referenced blob stays intact.
	data.setMod(ak.Blob(genID, orphanRef.SHA256), now.Add(-2*time.Hour))
	data.setMod(ak.Blob(oldGen, oldRef.SHA256), now.Add(-2*time.Hour))
	data.setMod(ak.Blob(genID, smallRef.SHA256), now.Add(-2*time.Hour))
	if deleted, err := pub.CollectBlobs(t.Context(), key, referenced, time.Hour, now); err != nil || deleted != 3 {
		t.Fatalf("aged orphan GC: deleted=%d err=%v, want 3", deleted, err)
	}
	if _, _, err := data.Get(t.Context(), ak.Blob(genID, ref.SHA256)); err != nil {
		t.Fatalf("referenced blob was deleted: %v", err)
	}

	// PITR mode protects unreferenced blobs within 7 days (+ clockError) and reclaims after.
	pub.enablePITR = true
	pitrRef, err := pub.PutBlob(t.Context(), key, gen, strings.NewReader("pitr-old"), 8, "text/plain")
	if err != nil {
		t.Fatal(err)
	}
	data.setMod(ak.Blob(genID, pitrRef.SHA256), now.Add(-3*24*time.Hour))
	if deleted, err := pub.CollectBlobs(t.Context(), key, referenced, time.Hour, now); err != nil || deleted != 0 {
		t.Fatalf("PITR window GC deleted early: deleted=%d err=%v", deleted, err)
	}
	data.setMod(ak.Blob(genID, pitrRef.SHA256), now.Add(-8*24*time.Hour))
	if deleted, err := pub.CollectBlobs(t.Context(), key, referenced, time.Hour, now); err != nil || deleted != 1 {
		t.Fatalf("post-PITR GC: deleted=%d err=%v, want 1", deleted, err)
	}
}
