package durable

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

type blobConflictStore struct {
	storetest.Streaming
	conflict bool
}

func (s *blobConflictStore) PutBlob(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	if s.conflict {
		return false, nil
	}
	return s.Memory.PutBlob(ctx, key, body, size)
}

func TestDurableBlobSidecarUploadStreamAndGC(t *testing.T) {
	ctx := t.Context()
	data := &blobConflictStore{Streaming: storetest.Streaming{Memory: storetest.New(time.Now)}}
	pub, err := start(ctx, data, storetest.New(time.Now), "v1/", 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	pub.enableJournal = true
	key := actor.Key{Namespace: "docs", ID: "big-doc"}
	reg := actor.Registry{key.Namespace: {
		Migrations: []string{"CREATE TABLE blobs(id INTEGER PRIMARY KEY, ref BLOB NOT NULL)"},
		Methods: map[string]actor.Method{
			"put": {Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
				_, err := turn.SQL.ExecContext(ctx, "INSERT OR REPLACE INTO blobs(id, ref) VALUES(1, ?)", req.Payload)
				return &actor.Response{}, err
			}},
			"get": {ReadOnly: true, Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				var ref []byte
				err := turn.SQL.QueryRowContext(ctx, "SELECT ref FROM blobs WHERE id=1").Scan(&ref)
				return &actor.Response{Payload: ref}, err
			}},
		},
	}}
	mgr, err := actor.NewManager(reg, pub, actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	seed := func(id string) string {
		t.Helper()
		_, err := mgr.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "put", IdempotencyKey: id, Payload: []byte("{}")})
		if err != nil {
			t.Fatal(err)
		}
		gen, err := pub.ActorGeneration(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		return gen
	}
	gen := seed("seed")
	payload := bytes.Repeat([]byte("godo-sidecar-123"), (18<<20)/16)
	_, ref, err := actor.WriteBlobAndCommit(ctx, mgr, pub, key, gen, "put", "big", "application/octet-stream", bytes.NewReader(payload), nil)
	if err != nil {
		t.Fatal(err)
	}
	ref2, err := pub.PutBlob(ctx, key, gen, bytes.NewReader(payload), int64(len(payload)), ref.ContentType)
	if err != nil || ref2 != ref {
		t.Fatalf("duplicate PutBlob = (%+v, %v)", ref2, err)
	}
	data.conflict = true
	if _, err := pub.PutBlobReader(ctx, key, gen, strings.NewReader("conflict-without-object"), ""); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("conditional conflict with no object = %v, want not found", err)
	}
	data.conflict = false

	var streamed bytes.Buffer
	if err := actor.StreamBlob(ctx, mgr, pub, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "get"}, nil, 0, func(chunk []byte) error {
		_, err := streamed.Write(chunk)
		return err
	}); err != nil || !bytes.Equal(streamed.Bytes(), payload) {
		t.Fatalf("large sidecar stream: bytes=%d error=%v", streamed.Len(), err)
	}
	smallRef, err := pub.PutBlobReader(ctx, key, gen, strings.NewReader("hello"), "text/plain")
	if err != nil {
		t.Fatal(err)
	}
	ak, genID, err := pub.parseBlobTarget(key, gen)
	if err != nil {
		t.Fatal(err)
	}
	smallKey := ak.Blob(genID, smallRef.Epoch, smallRef.SHA256)
	_, ver, err := data.Get(ctx, smallKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, applied, err := data.PutIfMatch(ctx, smallKey, []byte("HELLO"), ver); err != nil || !applied {
		t.Fatalf("replace test data: applied=%v err=%v", applied, err)
	}
	rc, err := pub.OpenBlob(ctx, key, smallRef)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(rc); err == nil {
		t.Fatal("expected verification error after object changed")
	}
	_ = rc.Close()

	// An orphan is indistinguishable from a recently superseded reference in
	// application-owned history. Retain all objects in the active generation.
	m, _, err := pub.read(ctx, ak)
	if err != nil {
		t.Fatal(err)
	}
	seed("supersede")
	now := time.Now()
	if deleted, err := pub.collectRetiredBlobs(ctx, store.BlobRoot, now.Add(30*24*time.Hour)); err != nil || deleted != 0 {
		t.Fatalf("active generation GC: deleted=%d err=%v", deleted, err)
	}
	path := filepath.Join(t.TempDir(), "history.sqlite")
	if _, err := pub.export(ctx, key, Point{TXID: m.Latest.Head.Pos.TXID}, path, now); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite3", "file:"+path+"?mode=ro&immutable=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var metadata []byte
	if err := db.QueryRowContext(ctx, "SELECT ref FROM blobs WHERE id=1").Scan(&metadata); err != nil {
		t.Fatal(err)
	}
	var restored actor.BlobRef
	if err := json.Unmarshal(metadata, &restored); err != nil || restored != ref {
		t.Fatalf("historical reference = %+v, %v", restored, err)
	}
	rc, err = pub.OpenBlob(ctx, key, restored)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := io.Copy(io.Discard, rc); err != nil || n != int64(len(payload)) {
		_ = rc.Close()
		t.Fatalf("read historical sidecar: bytes=%d error=%v", n, err)
	}
	_ = rc.Close()
	if !mgr.Evict(key) {
		t.Fatal("evict before DeleteAll")
	}
	if err := pub.DeleteAll(ctx, key, gen); err != nil {
		t.Fatal(err)
	}
	newGen := seed("new")
	if newGen == gen {
		t.Fatal("DeleteAll did not retire the generation")
	}
	if _, err := actor.CommitBlob(ctx, mgr, key, "put", "stale-generation", ref, nil); !errors.Is(err, actor.ErrMoved) {
		t.Fatalf("commit into recreated generation = %v, want moved", err)
	}
	newRef, err := pub.PutBlobReader(ctx, key, newGen, strings.NewReader("new"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, age := range []time.Duration{0, retention - time.Hour} {
		if deleted, err := pub.collectRetiredBlobs(ctx, store.BlobRoot, now.Add(age)); err != nil || deleted != 0 {
			t.Fatalf("retired GC at %s: deleted=%d err=%v, want 0", age, deleted, err)
		}
	}
	if deleted, err := pub.collectRetiredBlobs(ctx, store.BlobRoot, now.Add(retention+pub.clockError+time.Hour)); err != nil || deleted != 2 {
		t.Fatalf("post-retirement GC: deleted=%d err=%v, want 2", deleted, err)
	}
	if _, _, err := data.Get(ctx, smallKey); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("retired orphan still present: %v", err)
	}
	newBody, err := pub.OpenBlob(ctx, key, newRef)
	if err != nil {
		t.Fatalf("live generation sidecar was deleted: %v", err)
	}
	_ = newBody.Close()
}
