package durable

import (
	"bytes"
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

func TestNamespaceSchemaEphemeralCompatibility(t *testing.T) {
	regDurable := actor.Registry{
		"room": {Migrations: []string{"CREATE TABLE t(x INT)"}},
	}
	regEphemeral := actor.Registry{
		"room": {Ephemeral: true, Migrations: []string{"CREATE TABLE t(x INT)"}},
	}
	regRendezvous := actor.Registry{
		"room": {Ephemeral: true, RendezvousRouting: true, Migrations: []string{"CREATE TABLE t(x INT)"}},
	}
	sDur := RegistrySchemas(regDurable)
	sEph := RegistrySchemas(regEphemeral)
	sHRW := RegistrySchemas(regRendezvous)

	if sDur["room"].Ephemeral || sDur["room"].Rendezvous {
		t.Fatal("durable schema must have Ephemeral=false, Rendezvous=false")
	}
	if !sEph["room"].Ephemeral || sEph["room"].Rendezvous {
		t.Fatal("default ephemeral schema must have Ephemeral=true, Rendezvous=false")
	}
	if !sHRW["room"].Ephemeral || !sHRW["room"].Rendezvous {
		t.Fatal("rendezvous ephemeral schema must have Ephemeral=true, Rendezvous=true")
	}
	if sDur["room"].Equal(sEph["room"]) || sEph["room"].Equal(sHRW["room"]) {
		t.Fatal("mismatched durability/routing schemas must not be equal")
	}
	if sDur["room"].CompatibleWith(1, sEph["room"]) || sEph["room"].CompatibleWith(1, sDur["room"]) {
		t.Fatal("durable and ephemeral namespaces must not be compatible")
	}
	if sEph["room"].CompatibleWith(1, sHRW["room"]) || sHRW["room"].CompatibleWith(1, sEph["room"]) {
		t.Fatal("default lazy-claim and rendezvous ephemeral namespaces must not be compatible")
	}
	if !sEph["room"].CompatibleWith(1, sEph["room"]) || !sHRW["room"].CompatibleWith(1, sHRW["room"]) {
		t.Fatal("matching ephemeral schemas must be compatible")
	}
}

func TestEphemeralHandoffStoreAndOrphanGC(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	pub := node(t, mem, 15*time.Second)

	key := actor.Key{Namespace: "ephem", ID: "room-1"}
	payload := []byte("sqlite-snapshot-bytes")

	// Empty payload rejected.
	if _, err := pub.PutEphemeralHandoff(ctx, key, nil); err != actor.ErrInvalid {
		t.Fatalf("empty PutEphemeralHandoff = %v, want ErrInvalid", err)
	}

	handoffKey, err := pub.PutEphemeralHandoff(ctx, key, payload)
	if err != nil {
		t.Fatalf("PutEphemeralHandoff: %v", err)
	}
	if _, _, ok := store.ParseHandoffKey(handoffKey); !ok {
		t.Fatalf("invalid handoff key %q", handoffKey)
	}

	// Wrong actor key must be rejected without deleting the blob.
	if _, err := pub.TakeEphemeralHandoff(ctx, actor.Key{Namespace: "ephem", ID: "other"}, handoffKey); err != actor.ErrInvalid {
		t.Fatalf("wrong actor TakeEphemeralHandoff = %v, want ErrInvalid", err)
	}

	got, err := pub.TakeEphemeralHandoff(ctx, key, handoffKey)
	if err != nil {
		t.Fatalf("TakeEphemeralHandoff: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("TakeEphemeralHandoff = %q, want %q", got, payload)
	}
	// Second take must observe deletion.
	if _, err := pub.TakeEphemeralHandoff(ctx, key, handoffKey); err != actor.ErrNotFound {
		t.Fatalf("second TakeEphemeralHandoff = %v, want ErrNotFound", err)
	}

	// Orphan handoff blobs older than handoffOrphanTTL are swept by collect.
	orphanKey, err := pub.PutEphemeralHandoff(ctx, key, []byte("orphan"))
	if err != nil {
		t.Fatalf("put orphan: %v", err)
	}
	if err := pub.collect(ctx, time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("collect fresh: %v", err)
	}
	if _, _, err := mem.Get(ctx, orphanKey); err != nil {
		t.Fatalf("fresh handoff blob should not be collected: %v", err)
	}
	if err := pub.collect(ctx, time.Now().Add(handoffOrphanTTL+time.Minute)); err != nil {
		t.Fatalf("collect expired: %v", err)
	}
	if _, _, err := mem.Get(ctx, orphanKey); err != store.ErrNotFound {
		t.Fatalf("expired handoff blob should be collected, got err=%v", err)
	}
}

func TestDurableRoundTripHandoffABAAndDiskCleanup(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	reg := actor.Registry{
		"counter": {
			Migrations: []string{"CREATE TABLE c(n INTEGER NOT NULL); INSERT INTO c VALUES(0)"},
			Methods: map[string]actor.Method{
				"inc": {Retryable: true, Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					var v int64
					if err := tr.SQL.QueryRowContext(ctx, "UPDATE c SET n=n+1 RETURNING n").Scan(&v); err != nil {
						return nil, err
					}
					return &actor.Response{Payload: []byte(strconv.FormatInt(v, 10))}, nil
				}},
			},
		},
	}
	dirA, dirB := t.TempDir(), t.TempDir()
	assertEmpty := func(label, dir string) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("%s cache dir still has %d entries after drain", label, len(entries))
		}
	}

	// Node A1 claims epoch 1 and increments 1, 2, 3.
	pubA1 := node(t, mem, 15*time.Second)
	mgrA1, err := actor.NewManager(reg, pubA1, actor.Options{Dir: dirA})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		r, err := mgrA1.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "k1", Method: "inc", IdempotencyKey: "k" + strconv.Itoa(i)})
		if err != nil || string(r.Payload) != strconv.Itoa(i) {
			t.Fatalf("A1 inc %d = %v, %v", i, r, err)
		}
	}
	ep1, _ := mgrA1.LocalEpoch(actor.Key{Namespace: "counter", ID: "k1"})
	// Drain A1 (PublishAndRelease + os.RemoveAll(tempDir)).
	if err := mgrA1.DrainErr(nil); err != nil {
		t.Fatalf("DrainErr(A1): %v", err)
	}
	pubA1.Close()
	assertEmpty("A1", dirA)

	// Node B warms (handoff) at epoch 2 > epoch 1, increments 4, 5, and drains.
	pubB := node(t, mem, 15*time.Second)
	mgrB, err := actor.NewManager(reg, pubB, actor.Options{Dir: dirB})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgrB.Warm(ctx, actor.Key{Namespace: "counter", ID: "k1"}); err != nil {
		t.Fatalf("B Warm: %v", err)
	}
	ep2, _ := mgrB.LocalEpoch(actor.Key{Namespace: "counter", ID: "k1"})
	if ep2 <= ep1 {
		t.Fatalf("expected ep2 (%d) > ep1 (%d)", ep2, ep1)
	}
	for i := 4; i <= 5; i++ {
		r, err := mgrB.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "k1", Method: "inc", IdempotencyKey: "k" + strconv.Itoa(i)})
		if err != nil || string(r.Payload) != strconv.Itoa(i) {
			t.Fatalf("B inc %d = %v, %v", i, r, err)
		}
	}
	if err := mgrB.DrainErr(nil); err != nil {
		t.Fatalf("DrainErr(B): %v", err)
	}
	pubB.Close()
	assertEmpty("B", dirB)

	// Node A2 starts reusing dirA, warms (handoff B->A2) at epoch 3 > epoch 2, and increments to 6.
	pubA2 := node(t, mem, 15*time.Second)
	defer pubA2.Close()
	mgrA2, err := actor.NewManager(reg, pubA2, actor.Options{Dir: dirA})
	if err != nil {
		t.Fatal(err)
	}
	defer mgrA2.Close()
	if err := mgrA2.Warm(ctx, actor.Key{Namespace: "counter", ID: "k1"}); err != nil {
		t.Fatalf("A2 Warm: %v", err)
	}
	ep3, _ := mgrA2.LocalEpoch(actor.Key{Namespace: "counter", ID: "k1"})
	if ep3 <= ep2 {
		t.Fatalf("expected ep3 (%d) > ep2 (%d)", ep3, ep2)
	}
	r6, err := mgrA2.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "k1", Method: "inc", IdempotencyKey: "k6"})
	if err != nil || string(r6.Payload) != "6" {
		t.Fatalf("A2 inc 6 = %v, %v (want 6)", r6, err)
	}
}

func TestEphemeralLazyClaimAcquireAndRoundTripABA(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	reg := actor.Registry{
		"workspace": {
			Ephemeral:  true,
			Migrations: []string{"CREATE TABLE c(n INTEGER NOT NULL); INSERT INTO c VALUES(0)"},
			Methods: map[string]actor.Method{
				"inc": {Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					var v int64
					if err := tr.SQL.QueryRowContext(ctx, "UPDATE c SET n=n+1 RETURNING n").Scan(&v); err != nil {
						return nil, err
					}
					return &actor.Response{Payload: []byte(strconv.FormatInt(v, 10))}, nil
				}},
			},
		},
	}
	dirA, dirB := t.TempDir(), t.TempDir()
	key := actor.Key{Namespace: "workspace", ID: "sess-1"}

	// Node A1 claims epoch 1 in leader.json, executes 3 turns (0 data/do/ LTX objects!), drains + exports blob.
	pubA1 := node(t, mem, 15*time.Second)
	mgrA1, err := actor.NewManager(reg, pubA1, actor.Options{Dir: dirA})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		r, err := mgrA1.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "inc"})
		if err != nil || string(r.Payload) != strconv.Itoa(i) {
			t.Fatalf("A1 inc %d = %v, %v", i, r, err)
		}
	}
	ep1, ok := mgrA1.LocalEpoch(key)
	if !ok || ep1 != 1 {
		t.Fatalf("A1 LocalEpoch = (%d, %v), want (1, true)", ep1, ok)
	}
	// Verify zero LTX data objects were ever written for the ephemeral actor.
	dataObjs, err := mem.List(ctx, "data/do/")
	if err != nil || len(dataObjs) != 0 {
		t.Fatalf("expected 0 data/do/ objects for lazy-claim ephemeral, got %d (err=%v)", len(dataObjs), err)
	}
	var snap1 []byte
	var schema1 uint32
	mgrA1.DrainEphemeral(func(_ actor.Key, data []byte, schema uint32) {
		snap1 = append([]byte(nil), data...)
		schema1 = schema
	})
	mgrA1.Close()
	pubA1.Close()
	if entries, _ := os.ReadDir(dirA); len(entries) != 0 {
		t.Fatalf("dirA still has %d entries", len(entries))
	}
	hk1, err := node(t, mem, 15*time.Second).PutEphemeralHandoff(ctx, key, snap1)
	if err != nil {
		t.Fatal(err)
	}

	// Node B takes handoff blob, installs (claims epoch 2 > 1!), increments 4, 5, drains.
	pubB := node(t, mem, 15*time.Second)
	mgrB, err := actor.NewManager(reg, pubB, actor.Options{Dir: dirB})
	if err != nil {
		t.Fatal(err)
	}
	got1, err := pubB.TakeEphemeralHandoff(ctx, key, hk1)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgrB.InstallEphemeral(ctx, key, got1, schema1); err != nil {
		t.Fatalf("B InstallEphemeral: %v", err)
	}
	ep2, ok := mgrB.LocalEpoch(key)
	if !ok || ep2 <= ep1 {
		t.Fatalf("B LocalEpoch = (%d, %v), want > %d", ep2, ok, ep1)
	}
	for i := 4; i <= 5; i++ {
		r, err := mgrB.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "inc"})
		if err != nil || string(r.Payload) != strconv.Itoa(i) {
			t.Fatalf("B inc %d = %v, %v", i, r, err)
		}
	}
	var snap2 []byte
	var schema2 uint32
	mgrB.DrainEphemeral(func(_ actor.Key, data []byte, schema uint32) {
		snap2 = append([]byte(nil), data...)
		schema2 = schema
	})
	mgrB.Close()
	pubB.Close()
	if entries, _ := os.ReadDir(dirB); len(entries) != 0 {
		t.Fatalf("dirB still has %d entries", len(entries))
	}

	// Node A2 reuses dirA, installs (claims epoch 3 > 2!), increments to 6 with 0 data/do/ objects.
	pubA2 := node(t, mem, 15*time.Second)
	defer pubA2.Close()
	mgrA2, err := actor.NewManager(reg, pubA2, actor.Options{Dir: dirA})
	if err != nil {
		t.Fatal(err)
	}
	defer mgrA2.Close()
	if err := mgrA2.InstallEphemeral(ctx, key, snap2, schema2); err != nil {
		t.Fatalf("A2 InstallEphemeral: %v", err)
	}
	ep3, ok := mgrA2.LocalEpoch(key)
	if !ok || ep3 <= ep2 {
		t.Fatalf("A2 LocalEpoch = (%d, %v), want > %d", ep3, ok, ep2)
	}
	r6, err := mgrA2.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "inc"})
	if err != nil || string(r6.Payload) != "6" {
		t.Fatalf("A2 inc 6 = %v, %v (want 6)", r6, err)
	}
	dataObjs, err = mem.List(ctx, "data/do/")
	if err != nil || len(dataObjs) != 0 {
		t.Fatalf("expected 0 data/do/ objects after full A1->B->A2, got %d (err=%v)", len(dataObjs), err)
	}
}
