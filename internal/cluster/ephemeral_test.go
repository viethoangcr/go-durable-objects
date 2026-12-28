package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type testBlobStore struct {
	mu    sync.Mutex
	blobs map[string][]byte
}

func newTestBlobStore() *testBlobStore {
	return &testBlobStore{blobs: make(map[string][]byte)}
}

func (s *testBlobStore) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.blobs)
}

type ephemeralTestDir struct {
	self          durable.Peer
	mu            sync.Mutex
	peers         map[store.ID]durable.Peer
	blobs         *testBlobStore
	ownerCalls    atomic.Int32
	observeCalls  atomic.Int32
	putCalls      atomic.Int32
	takeCalls     atomic.Int32
	deleteCalls   atomic.Int32
	ownerOverride func(context.Context, actor.Key) (store.ID, uint64, uint32, error)
}

func (d *ephemeralTestDir) Self() durable.Peer { return d.self }
func (d *ephemeralTestDir) Ready() bool        { return true }
func (d *ephemeralTestDir) Discover(context.Context, map[store.ID]durable.Peer) (map[store.ID]durable.Peer, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make(map[store.ID]durable.Peer, len(d.peers))
	for id, p := range d.peers {
		out[id] = p.Clone()
	}
	return out, nil
}
func (d *ephemeralTestDir) Owner(ctx context.Context, k actor.Key) (store.ID, uint64, uint32, error) {
	d.ownerCalls.Add(1)
	if d.ownerOverride != nil {
		return d.ownerOverride(ctx, k)
	}
	return store.ID{}, 0, 0, errors.New("Owner must not be called for ephemeral namespaces")
}
func (d *ephemeralTestDir) Observe(context.Context, store.ID) (durable.Peer, bool, error) {
	d.observeCalls.Add(1)
	return durable.Peer{}, false, errors.New("Observe must not be called for ephemeral namespaces")
}
func (d *ephemeralTestDir) AnnounceDrain(context.Context, bool) error { return nil }
func (d *ephemeralTestDir) AnnounceCordon(context.Context) error      { return nil }

func (d *ephemeralTestDir) PutEphemeralHandoff(_ context.Context, k actor.Key, data []byte) (string, error) {
	d.putCalls.Add(1)
	ak, err := store.NewActorKey("v1/", k.Namespace, k.ID)
	if err != nil {
		return "", err
	}
	hk := ak.Handoff(store.NewID())
	d.blobs.mu.Lock()
	d.blobs.blobs[hk] = append([]byte(nil), data...)
	d.blobs.mu.Unlock()
	return hk, nil
}

func (d *ephemeralTestDir) TakeEphemeralHandoff(_ context.Context, k actor.Key, handoffKey string) ([]byte, error) {
	d.takeCalls.Add(1)
	ak, err := store.NewActorKey("v1/", k.Namespace, k.ID)
	if err != nil {
		return nil, actor.ErrInvalid
	}
	parsed, _, ok := store.ParseHandoffKey(handoffKey)
	if !ok || parsed != ak {
		return nil, actor.ErrInvalid
	}
	d.blobs.mu.Lock()
	data, exists := d.blobs.blobs[handoffKey]
	delete(d.blobs.blobs, handoffKey)
	d.blobs.mu.Unlock()
	if !exists {
		return nil, actor.ErrNotFound
	}
	return data, nil
}

func (d *ephemeralTestDir) DeleteEphemeralHandoff(_ context.Context, handoffKey string) {
	d.deleteCalls.Add(1)
	d.blobs.mu.Lock()
	delete(d.blobs.blobs, handoffKey)
	d.blobs.mu.Unlock()
}

func startTestNode(t *testing.T, id store.ID, reg actor.Registry, sharedBlobs *testBlobStore, pub actor.Publisher) (*Router, *actor.Manager, *ephemeralTestDir, string, func()) {
	t.Helper()
	return startTestNodeInDir(t, id, reg, sharedBlobs, pub, t.TempDir())
}

func startTestNodeInDir(t *testing.T, id store.ID, reg actor.Registry, sharedBlobs *testBlobStore, pub actor.Publisher, cacheDir string) (*Router, *actor.Manager, *ephemeralTestDir, string, func()) {
	t.Helper()
	mgr, err := actor.NewManager(reg, pub, actor.Options{Dir: cacheDir})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	peer := durable.Peer{
		Node:       id,
		Address:    ln.Addr().String(),
		MaxSchema:  1,
		Namespaces: durable.RegistrySchemas(reg),
	}
	dir := &ephemeralTestDir{
		self:  peer,
		peers: map[store.ID]durable.Peer{id: peer},
		blobs: sharedBlobs,
	}
	r, err := New(t.Context(), dir, mgr, reg, insecure.NewCredentials(), 60*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterInternalActorServiceServer(srv, r)
	go srv.Serve(ln)
	cleanup := func() {
		srv.Stop()
		r.Close()
		mgr.Close()
	}
	return r, mgr, dir, ln.Addr().String(), cleanup
}

func TestEphemeralRendezvousRoutingAndBlobHandoff(t *testing.T) {
	type customState struct {
		Count int `json:"count"`
	}
	reg := actor.Registry{
		"esql": {
			Ephemeral:         true,
			RendezvousRouting: true,
			Migrations:        []string{"CREATE TABLE c(n INTEGER NOT NULL); INSERT INTO c VALUES(0)"},
			Methods: map[string]actor.Method{
				"inc": {Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					var v int64
					if err := tr.SQL.QueryRowContext(ctx, "UPDATE c SET n=n+1 RETURNING n").Scan(&v); err != nil {
						return nil, err
					}
					return &actor.Response{Payload: []byte(strconv.FormatInt(v, 10))}, nil
				}},
				"get": {ReadOnly: true, Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					var v int64
					if err := tr.SQL.QueryRowContext(ctx, "SELECT n FROM c").Scan(&v); err != nil {
						return nil, err
					}
					return &actor.Response{Payload: []byte(strconv.FormatInt(v, 10))}, nil
				}},
			},
		},
		"eram": {
			Ephemeral:         true,
			RendezvousRouting: true,
			NewState:          func(actor.Key) any { return &customState{} },
			Snapshot:          func(st any) ([]byte, error) { return json.Marshal(st.(*customState)) },
			Restore: func(_ actor.Key, data []byte) (any, error) {
				s := &customState{}
				return s, json.Unmarshal(data, s)
			},
			Methods: map[string]actor.Method{
				"inc": {Handle: func(_ context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					s, _ := actor.StateAs[*customState](tr)
					s.Count++
					return &actor.Response{Payload: []byte(strconv.Itoa(s.Count))}, nil
				}},
			},
		},
		"secrets": actor.EphemeralKVDefinition(actor.EphemeralKVOptions{RendezvousRouting: true}),
	}

	sharedBlobs := newTestBlobStore()
	var pubA, pubB = actor.NewVolatile(1 << 20), actor.NewVolatile(1 << 20)
	idA, idB := store.ID{1}, store.ID{2}
	rA, _, dirA, _, stopA := startTestNode(t, idA, reg, sharedBlobs, pubA)
	defer stopA()
	rB, _, dirB, _, stopB := startTestNode(t, idB, reg, sharedBlobs, pubB)
	defer stopB()

	// Share full peer map between both routers.
	allPeers := map[store.ID]durable.Peer{idA: dirA.self, idB: dirB.self}
	for _, r := range []*Router{rA, rB} {
		r.mu.Lock()
		r.peers = map[store.ID]durable.Peer{idA: dirA.self.Clone(), idB: dirB.self.Clone()}
		r.mu.Unlock()
	}
	dirA.mu.Lock()
	dirA.peers = allPeers
	dirA.mu.Unlock()
	dirB.mu.Lock()
	dirB.peers = allPeers
	dirB.mu.Unlock()

	// Pick an ID whose Rendezvous owner is node A.
	var keySQL, keyRAM, keySec actor.Key
	for i := range 200 {
		cand := actor.Key{Namespace: "esql", ID: "k-" + strconv.Itoa(i)}
		if preferredForActor(cand, allPeers, 0, rA.schemas["esql"], store.ID{}, nil).Node == idA {
			keySQL = cand
			break
		}
	}
	for i := range 200 {
		cand := actor.Key{Namespace: "eram", ID: "r-" + strconv.Itoa(i)}
		if preferredForActor(cand, allPeers, 0, rA.schemas["eram"], store.ID{}, nil).Node == idA {
			keyRAM = cand
			break
		}
	}
	for i := range 200 {
		cand := actor.Key{Namespace: "secrets", ID: "s-" + strconv.Itoa(i)}
		if preferredForActor(cand, allPeers, 0, rA.schemas["secrets"], store.ID{}, nil).Node == idA {
			keySec = cand
			break
		}
	}

	ctx := t.Context()
	// Invoke via node B; Rendezvous forwards to node A with 0 Owner/Observe calls!
	for i := 1; i <= 3; i++ {
		resp, err := rB.Invoke(ctx, &actor.Request{Namespace: keySQL.Namespace, ActorId: keySQL.ID, Method: "inc"})
		if err != nil || string(resp.Payload) != strconv.Itoa(i) {
			t.Fatalf("esql inc %d = %v, %v", i, resp, err)
		}
	}
	for i := 1; i <= 2; i++ {
		resp, err := rB.Invoke(ctx, &actor.Request{Namespace: keyRAM.Namespace, ActorId: keyRAM.ID, Method: "inc"})
		if err != nil || string(resp.Payload) != strconv.Itoa(i) {
			t.Fatalf("eram inc %d = %v, %v", i, resp, err)
		}
	}
	if _, err := rB.Invoke(ctx, &actor.Request{
		Namespace: keySec.Namespace, ActorId: keySec.ID, Method: "set",
		Payload: []byte(`{"key":"tok","value":"c2VjcmV0","ttl_ms":60000}`),
	}); err != nil {
		t.Fatalf("secrets set: %v", err)
	}

	if dirA.ownerCalls.Load() != 0 || dirB.ownerCalls.Load() != 0 || dirA.observeCalls.Load() != 0 || dirB.observeCalls.Load() != 0 {
		t.Fatalf("expected 0 Owner/Observe calls for ephemeral traffic, got A=(%d,%d) B=(%d,%d)",
			dirA.ownerCalls.Load(), dirA.observeCalls.Load(), dirB.ownerCalls.Load(), dirB.observeCalls.Load())
	}

	// Drain node A: transfers esql + eram via blob handoff to node B, skips secrets (0 blobs for secrets!).
	if err := rA.DrainErr(ctx); err != nil {
		t.Fatalf("DrainErr(A): %v", err)
	}
	if dirA.putCalls.Load() != 2 || dirB.takeCalls.Load() != 2 {
		t.Fatalf("expected exactly 2 blob handoffs (esql + eram, NOT secrets), got put=%d take=%d",
			dirA.putCalls.Load(), dirB.takeCalls.Load())
	}
	if sharedBlobs.len() != 0 {
		t.Fatalf("expected temporary handoff blobs deleted after Take, remaining=%d", sharedBlobs.len())
	}

	// Mark node A as draining on node B (as discovery would).
	rB.mu.Lock()
	rB.markDrainingLocked(idA)
	rB.mu.Unlock()

	// Node B now serves preserved state for esql (4) and eram (3), while secrets started fresh!
	respSQL, err := rB.Invoke(ctx, &actor.Request{Namespace: keySQL.Namespace, ActorId: keySQL.ID, Method: "inc"})
	if err != nil || string(respSQL.Payload) != "4" {
		t.Fatalf("esql after handoff = %v, %v (want 4)", respSQL, err)
	}
	respRAM, err := rB.Invoke(ctx, &actor.Request{Namespace: keyRAM.Namespace, ActorId: keyRAM.ID, Method: "inc"})
	if err != nil || string(respRAM.Payload) != "3" {
		t.Fatalf("eram after handoff = %v, %v (want 3)", respRAM, err)
	}
	respSec, err := rB.Invoke(ctx, &actor.Request{
		Namespace: keySec.Namespace, ActorId: keySec.ID, Method: "get",
		Payload: []byte(`{"key":"tok"}`),
	})
	if err != nil || string(respSec.Payload) != "{}" {
		t.Fatalf("secrets must NOT be handed off via blob storage; got %q err=%v", respSec.GetPayload(), err)
	}
}

func TestRouterSyncActorRoutesToWarmOwner(t *testing.T) {
	reg := actor.Registry{
		"ephem": {Ephemeral: true, Methods: map[string]actor.Method{
			"ok": {ReadOnly: true, Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
				return &actor.Response{}, nil
			}},
		}},
		"wb": {
			WriteBehindWindow: 5 * time.Second,
			Migrations:        []string{"CREATE TABLE t(n INT)"},
			Methods: map[string]actor.Method{
				"put": {Retryable: true, Handle: func(ctx context.Context, tr *actor.Turn, _ *actor.Request) (*actor.Response, error) {
					_, err := tr.SQL.ExecContext(ctx, "INSERT INTO t VALUES(1)")
					return &actor.Response{}, err
				}},
			},
		},
	}
	sharedBlobs := newTestBlobStore()
	idA, idB := store.ID{10}, store.ID{11}
	rA, _, dirA, _, stopA := startTestNode(t, idA, reg, sharedBlobs, actor.NewVolatile(1<<20))
	defer stopA()
	rB, _, dirB, _, stopB := startTestNode(t, idB, reg, sharedBlobs, actor.NewVolatile(1<<20))
	defer stopB()

	for _, r := range []*Router{rA, rB} {
		r.mu.Lock()
		r.peers = map[store.ID]durable.Peer{idA: dirA.self.Clone(), idB: dirB.self.Clone()}
		r.mu.Unlock()
	}
	dirB.ownerOverride = func(_ context.Context, k actor.Key) (store.ID, uint64, uint32, error) {
		return idA, 1, 1, nil
	}
	// Sync on ephemeral returns ErrInvalid.
	if err := rB.SyncActor(t.Context(), actor.Key{Namespace: "ephem", ID: "x"}); !errors.Is(err, actor.ErrInvalid) {
		t.Fatalf("SyncActor(ephem) = %v, want ErrInvalid", err)
	}
	// Sync on durable forwards cleanly to owner node A.
	if err := rB.SyncActor(t.Context(), actor.Key{Namespace: "wb", ID: "a1"}); err != nil {
		t.Fatalf("SyncActor(wb) = %v, want nil", err)
	}
}

func TestRoundTripHandoffABA_EphemeralAndDurable(t *testing.T) {
	ctx := t.Context()
	reg := actor.Registry{
		"esql": {
			Ephemeral:         true,
			RendezvousRouting: true,
			Migrations:        []string{"CREATE TABLE c(n INTEGER NOT NULL); INSERT INTO c VALUES(0)"},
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
		"dur": {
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

	assertDirEmpty := func(label, dir string) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", label, err)
		}
		if len(entries) != 0 {
			t.Fatalf("%s cache dir still has %d leftover entries after drain", label, len(entries))
		}
	}

	// --- Part 1: Ephemeral SQL-backed A1 -> B -> A2 (reusing A1's cache dir!) ---
	sharedBlobs := newTestBlobStore()
	dirA := t.TempDir()
	dirB := t.TempDir()
	idA1, idB, idA2 := store.ID{21}, store.ID{22}, store.ID{23}

	rA1, _, dA1, _, stopA1 := startTestNodeInDir(t, idA1, reg, sharedBlobs, actor.NewVolatile(1<<20), dirA)
	rB, _, dB, _, stopB := startTestNodeInDir(t, idB, reg, sharedBlobs, actor.NewVolatile(1<<20), dirB)
	defer stopB()

	peers1 := map[store.ID]durable.Peer{idA1: dA1.self, idB: dB.self}
	for _, r := range []*Router{rA1, rB} {
		r.mu.Lock()
		r.peers = map[store.ID]durable.Peer{idA1: dA1.self.Clone(), idB: dB.self.Clone()}
		r.mu.Unlock()
	}

	var eKey actor.Key
	for i := range 200 {
		cand := actor.Key{Namespace: "esql", ID: "aba-" + strconv.Itoa(i)}
		if preferredForActor(cand, peers1, 0, rA1.schemas["esql"], store.ID{}, nil).Node == idA1 {
			eKey = cand
			break
		}
	}

	// Step 1: A1 serves 1, 2, 3.
	for i := 1; i <= 3; i++ {
		resp, err := rA1.Invoke(ctx, &actor.Request{Namespace: eKey.Namespace, ActorId: eKey.ID, Method: "inc"})
		if err != nil || string(resp.Payload) != strconv.Itoa(i) {
			t.Fatalf("A1 inc %d = %v, %v", i, resp, err)
		}
	}

	// Step 2: A1 -> B handoff, A1 stops; A1's disk cache dir must be completely empty.
	if err := rA1.DrainErr(ctx); err != nil {
		t.Fatalf("DrainErr(A1): %v", err)
	}
	stopA1()
	assertDirEmpty("A1", dirA)

	// Step 3: B serves 4, 5.
	rB.mu.Lock()
	delete(rB.peers, idA1)
	rB.mu.Unlock()
	for i := 4; i <= 5; i++ {
		resp, err := rB.Invoke(ctx, &actor.Request{Namespace: eKey.Namespace, ActorId: eKey.ID, Method: "inc"})
		if err != nil || string(resp.Payload) != strconv.Itoa(i) {
			t.Fatalf("B inc %d = %v, %v", i, resp, err)
		}
	}

	// Step 4: A2 starts on the SAME dirA path; B -> A2 handoff; B's disk dir must be empty.
	rA2, _, dA2, _, stopA2 := startTestNodeInDir(t, idA2, reg, sharedBlobs, actor.NewVolatile(1<<20), dirA)
	defer stopA2()
	for _, r := range []*Router{rB, rA2} {
		r.mu.Lock()
		r.peers = map[store.ID]durable.Peer{idB: dB.self.Clone(), idA2: dA2.self.Clone()}
		r.mu.Unlock()
	}
	if err := rB.DrainErr(ctx); err != nil {
		t.Fatalf("DrainErr(B): %v", err)
	}
	assertDirEmpty("B", dirB)
	if sharedBlobs.len() != 0 {
		t.Fatalf("expected 0 leftover handoff blobs, got %d", sharedBlobs.len())
	}

	// Step 5: A2 serves 6 with full state continuity and zero stale disk data.
	rA2.mu.Lock()
	rA2.markDrainingLocked(idB)
	rA2.mu.Unlock()
	resp, err := rA2.Invoke(ctx, &actor.Request{Namespace: eKey.Namespace, ActorId: eKey.ID, Method: "inc"})
	if err != nil || string(resp.Payload) != "6" {
		t.Fatalf("A2 inc after B->A2 handoff = %v, %v (want 6)", resp, err)
	}
}

type sharedLeaseTable struct {
	mu     sync.Mutex
	owners map[actor.Key]leaseRecord
	blobs  map[string][]byte
	peers  map[store.ID]durable.Peer
}

type leaseRecord struct {
	owner store.ID
	epoch uint64
}

type lazyLeaseNode struct {
	table      *sharedLeaseTable
	self       durable.Peer
	ownerCalls atomic.Int32
	publishes  atomic.Int32
	validates  atomic.Int32
}

type lazyLeaseSession struct {
	node   *lazyLeaseNode
	key    actor.Key
	epoch  uint64
	mu     sync.Mutex
	closed bool
}

func (s *lazyLeaseSession) Epoch() uint64 { return s.epoch }
func (s *lazyLeaseSession) Publish(context.Context, actor.Head, actor.Head, []byte) error {
	s.node.publishes.Add(1)
	return errors.New("Publish must not be called on ephemeral session")
}
func (s *lazyLeaseSession) Validate(context.Context, actor.Head) error {
	s.node.validates.Add(1)
	return errors.New("Validate must not be called on ephemeral session")
}
func (s *lazyLeaseSession) ValidateLocal(actor.Head) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return actor.ErrUnavailable
	}
	return nil
}
func (s *lazyLeaseSession) Close(context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	s.node.table.mu.Lock()
	rec := s.node.table.owners[s.key]
	if rec.owner == s.node.self.Node && rec.epoch == s.epoch {
		rec.owner = store.ID{}
		s.node.table.owners[s.key] = rec
	}
	s.node.table.mu.Unlock()
	return nil
}

func (n *lazyLeaseNode) Acquire(context.Context, actor.Key, string, uint32) (actor.Session, actor.Head, error) {
	return nil, actor.Head{}, errors.New("Acquire must not be called for ephemeral")
}
func (n *lazyLeaseNode) AcquireEphemeral(_ context.Context, key actor.Key, _ uint32) (actor.Session, error) {
	n.table.mu.Lock()
	defer n.table.mu.Unlock()
	rec := n.table.owners[key]
	if rec.owner != (store.ID{}) && rec.owner != n.self.Node {
		return nil, actor.ErrMoved
	}
	rec.owner = n.self.Node
	rec.epoch++
	n.table.owners[key] = rec
	return &lazyLeaseSession{node: n, key: key, epoch: rec.epoch}, nil
}
func (n *lazyLeaseNode) Self() durable.Peer { return n.self }
func (n *lazyLeaseNode) Ready() bool        { return true }
func (n *lazyLeaseNode) Discover(context.Context, map[store.ID]durable.Peer) (map[store.ID]durable.Peer, error) {
	n.table.mu.Lock()
	defer n.table.mu.Unlock()
	out := make(map[store.ID]durable.Peer, len(n.table.peers))
	for id, p := range n.table.peers {
		out[id] = p.Clone()
	}
	return out, nil
}
func (n *lazyLeaseNode) Owner(_ context.Context, key actor.Key) (store.ID, uint64, uint32, error) {
	n.ownerCalls.Add(1)
	n.table.mu.Lock()
	defer n.table.mu.Unlock()
	rec := n.table.owners[key]
	return rec.owner, rec.epoch, 0, nil
}
func (n *lazyLeaseNode) Observe(_ context.Context, id store.ID) (durable.Peer, bool, error) {
	n.table.mu.Lock()
	defer n.table.mu.Unlock()
	p, ok := n.table.peers[id]
	if !ok {
		return durable.Peer{}, true, nil
	}
	return p.Clone(), false, nil
}
func (n *lazyLeaseNode) AnnounceDrain(context.Context, bool) error { return nil }
func (n *lazyLeaseNode) AnnounceCordon(context.Context) error      { return nil }
func (n *lazyLeaseNode) PutEphemeralHandoff(_ context.Context, k actor.Key, data []byte) (string, error) {
	ak, err := store.NewActorKey("v1/", k.Namespace, k.ID)
	if err != nil {
		return "", err
	}
	hk := ak.Handoff(store.NewID())
	n.table.mu.Lock()
	n.table.blobs[hk] = append([]byte(nil), data...)
	n.table.mu.Unlock()
	return hk, nil
}
func (n *lazyLeaseNode) TakeEphemeralHandoff(_ context.Context, k actor.Key, handoffKey string) ([]byte, error) {
	ak, err := store.NewActorKey("v1/", k.Namespace, k.ID)
	if err != nil {
		return nil, actor.ErrInvalid
	}
	parsed, _, ok := store.ParseHandoffKey(handoffKey)
	if !ok || parsed != ak {
		return nil, actor.ErrInvalid
	}
	n.table.mu.Lock()
	data, exists := n.table.blobs[handoffKey]
	delete(n.table.blobs, handoffKey)
	n.table.mu.Unlock()
	if !exists {
		return nil, actor.ErrNotFound
	}
	return data, nil
}
func (n *lazyLeaseNode) DeleteEphemeralHandoff(_ context.Context, handoffKey string) {
	n.table.mu.Lock()
	delete(n.table.blobs, handoffKey)
	n.table.mu.Unlock()
}

func TestEphemeralDefaultLazyClaimStickyHPAScaleUpAndABA(t *testing.T) {
	ctx := t.Context()
	reg := actor.Registry{
		"ws": {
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
	table := &sharedLeaseTable{
		owners: make(map[actor.Key]leaseRecord),
		blobs:  make(map[string][]byte),
		peers:  make(map[store.ID]durable.Peer),
	}
	schemas := durable.RegistrySchemas(reg)
	startNode := func(id store.ID, cacheDir string) (*Router, *actor.Manager, *lazyLeaseNode, func()) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		peer := durable.Peer{Node: id, Address: ln.Addr().String(), MaxSchema: 1, Namespaces: schemas}
		nd := &lazyLeaseNode{table: table, self: peer}
		table.mu.Lock()
		table.peers[id] = peer
		table.mu.Unlock()
		mgr, err := actor.NewManager(reg, nd, actor.Options{Dir: cacheDir})
		if err != nil {
			t.Fatal(err)
		}
		r, err := New(ctx, nd, mgr, reg, insecure.NewCredentials(), 60*time.Second, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.SetLocalFirstColdPlacement(true)
		srv := grpc.NewServer()
		pb.RegisterInternalActorServiceServer(srv, r)
		go srv.Serve(ln)
		return r, mgr, nd, func() {
			srv.Stop()
			r.Close()
			mgr.Close()
		}
	}
	syncPeers := func(routers ...*Router) {
		table.mu.Lock()
		snap := make(map[store.ID]durable.Peer, len(table.peers))
		for id, p := range table.peers {
			snap[id] = p.Clone()
		}
		table.mu.Unlock()
		for _, r := range routers {
			r.mu.Lock()
			m := make(map[store.ID]durable.Peer, len(snap))
			for id, p := range snap {
				m[id] = p.Clone()
			}
			r.peers = m
			r.mu.Unlock()
		}
	}

	dirA, dirB := t.TempDir(), t.TempDir()
	idA1, idB, idA2 := store.ID{31}, store.ID{32}, store.ID{33}
	rA1, mgrA1, nA1, stopA1 := startNode(idA1, dirA)
	rB, mgrB, nB, stopB := startNode(idB, dirB)
	defer stopB()
	syncPeers(rA1, rB)

	key := actor.Key{Namespace: "ws", ID: "sticky-1"}
	for i := 1; i <= 3; i++ {
		resp, err := rA1.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "inc"})
		if err != nil || string(resp.Payload) != strconv.Itoa(i) {
			t.Fatalf("A1 inc %d = %v, %v", i, resp, err)
		}
	}
	if ep, ok := mgrA1.LocalEpoch(key); !ok || ep != 1 {
		t.Fatalf("expected A1 to own sticky-1 locally at epoch 1, got (%d, %v)", ep, ok)
	}
	ownersAfterCold := nA1.ownerCalls.Load()
	for i := 4; i <= 10; i++ {
		resp, err := rA1.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "inc"})
		if err != nil || string(resp.Payload) != strconv.Itoa(i) {
			t.Fatalf("A1 warm inc %d = %v, %v", i, resp, err)
		}
	}
	if nA1.ownerCalls.Load() != ownersAfterCold {
		t.Fatalf("expected 0 extra Owner GETs on warm sticky turns, got %d", nA1.ownerCalls.Load()-ownersAfterCold)
	}

	// Drain A1 -> blob handoff to B (epoch 2), A1 disk dir empty.
	if err := rA1.DrainErr(ctx); err != nil {
		t.Fatalf("DrainErr(A1): %v", err)
	}
	stopA1()
	table.mu.Lock()
	delete(table.peers, idA1)
	table.mu.Unlock()
	if entries, _ := os.ReadDir(dirA); len(entries) != 0 {
		t.Fatalf("dirA still has %d entries after drain", len(entries))
	}
	if ep, ok := mgrB.LocalEpoch(key); !ok || ep != 2 {
		t.Fatalf("expected B to own sticky-1 at epoch 2 after handoff, got (%d, %v)", ep, ok)
	}

	// A2 joins BEFORE B drains (HPA scale-up / rolling replacement): traffic on A2
	// forwards to pinned owner B via leader.json (0 rebalance reset!).
	rA2, mgrA2, nA2, stopA2 := startNode(idA2, dirA)
	defer stopA2()
	syncPeers(rB, rA2)
	for i := 11; i <= 12; i++ {
		resp, err := rA2.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "inc"})
		if err != nil || string(resp.Payload) != strconv.Itoa(i) {
			t.Fatalf("A2->B forward inc %d = %v, %v", i, resp, err)
		}
	}
	if mgrA2.HasResident(key) {
		t.Fatal("A2 must not cold-activate sticky-1 while B holds leader.json epoch 2")
	}

	// B drains -> blob handoff to A2 (epoch 3), B disk dir empty, 0 leftover blobs.
	if err := rB.DrainErr(ctx); err != nil {
		t.Fatalf("DrainErr(B): %v", err)
	}
	table.mu.Lock()
	delete(table.peers, idB)
	remBlobs := len(table.blobs)
	table.mu.Unlock()
	if entries, _ := os.ReadDir(dirB); len(entries) != 0 {
		t.Fatalf("dirB still has %d entries after drain", len(entries))
	}
	if remBlobs != 0 {
		t.Fatalf("expected 0 leftover handoff blobs, got %d", remBlobs)
	}
	syncPeers(rA2)
	if ep, ok := mgrA2.LocalEpoch(key); !ok || ep != 3 {
		t.Fatalf("expected A2 to own sticky-1 at epoch 3, got (%d, %v)", ep, ok)
	}
	resp, err := rA2.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "inc"})
	if err != nil || string(resp.Payload) != "13" {
		t.Fatalf("A2 inc 13 = %v, %v (want 13)", resp, err)
	}
	if nA1.publishes.Load() != 0 || nB.publishes.Load() != 0 || nA2.publishes.Load() != 0 ||
		nA1.validates.Load() != 0 || nB.validates.Load() != 0 || nA2.validates.Load() != 0 {
		t.Fatal("ephemeral lazy-claim sessions must never call Publish or Validate")
	}
}
