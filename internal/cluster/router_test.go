package cluster

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type testDirectory struct {
	directory
	old, current durable.Peer
}

func (d testDirectory) Self() durable.Peer { return durable.Peer{Node: durable.NodeID{3}} }
func (d testDirectory) Ready() bool        { return true }
func (d testDirectory) AnnounceCordon(context.Context) error {
	return nil
}
func (d testDirectory) Discover(context.Context, map[durable.NodeID]durable.Peer) (map[durable.NodeID]durable.Peer, error) {
	return map[durable.NodeID]durable.Peer{d.old.Node: d.old, d.current.Node: d.current}, nil
}
func (d testDirectory) Owner(context.Context, actor.Key) (durable.NodeID, uint64, uint32, error) {
	return d.current.Node, 8, 2, nil
}
func (d testDirectory) Observe(_ context.Context, id durable.NodeID) (durable.Peer, bool, error) {
	if id != d.current.Node {
		return durable.Peer{}, false, errors.New("wrong refresh")
	}
	return d.current, false, nil
}

type endpoint struct {
	pb.UnimplementedInternalActorServiceServer
	first error
	then  error // every later call
	calls atomic.Int32
}

type omittingDirectory struct {
	testDirectory
	omit      atomic.Bool
	refreshed chan struct{}
}

func (d *omittingDirectory) Discover(ctx context.Context, previous map[durable.NodeID]durable.Peer) (map[durable.NodeID]durable.Peer, error) {
	if !d.omit.Load() {
		return d.testDirectory.Discover(ctx, previous)
	}
	// Wait for the next scan to observe that the omission was installed.
	if _, ok := previous[d.current.Node]; !ok {
		select {
		case d.refreshed <- struct{}{}:
		default:
		}
	}
	return map[durable.NodeID]durable.Peer{}, nil
}

func TestDiscoveryOmissionDrainsActiveConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	s := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		close(entered)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return h(ctx, req)
		}
	}))
	defer s.Stop()
	end := new(endpoint)
	pb.RegisterInternalActorServiceServer(s, end)
	go s.Serve(l)
	d := &omittingDirectory{refreshed: make(chan struct{}, 1)}
	d.current = durable.Peer{Node: durable.NodeID{2}, Address: l.Addr().String(), MaxSchema: 2}
	add := actor.Method{Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
		panic("unexpected local dispatch")
	}}
	reg := actor.Registry{"counter": {Methods: map[string]actor.Method{"add": add}}}
	r, err := New(ctx, d, nil, reg, insecure.NewCredentials(), 120*time.Millisecond, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	done := make(chan error, 1)
	go func() {
		res, err := r.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "a", Method: "add", IdempotencyKey: "once"})
		if err == nil && string(res.GetPayload()) != "ok" {
			err = errors.New("lost response")
		}
		done <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// A second caller has borrowed the same connection but has not sent
	// its RPC yet. The first completed call must not close it either.
	_, releaseSecond, err := r.Borrow(d.current)
	if err != nil {
		t.Fatal(err)
	}
	releaseSecond = sync.OnceFunc(releaseSecond)
	defer releaseSecond()
	r.mu.Lock()
	conn := r.conns[d.current.Node]
	r.mu.Unlock()
	d.omit.Store(true)
	select {
	case <-d.refreshed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	r.mu.Lock()
	_, present := r.peers[d.current.Node]
	_, pooled := r.conns[d.current.Node]
	r.mu.Unlock()
	if present || pooled || conn == nil || conn.GetState() == connectivity.Shutdown {
		t.Fatal("omitted peer remained eligible or active RPC was canceled")
	}
	close(release)
	select {
	case err := <-done:
		if err != nil || end.calls.Load() != 1 {
			t.Fatalf("calls=%d err=%v", end.calls.Load(), err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if conn.GetState() == connectivity.Shutdown {
		t.Fatal("closed while a second borrower still held the connection")
	}
	releaseSecond()
	if conn.GetState() != connectivity.Shutdown {
		t.Fatal("retired connection leaked after final RPC")
	}
}

func (e *endpoint) ForwardInvoke(ctx context.Context, req *actor.Request) (*actor.Response, error) {
	if e.calls.Add(1) == 1 && e.first != nil {
		if status.Convert(e.first).Message() == "Overloaded" {
			grpc.SetTrailer(ctx, metadata.Pairs("overloaded", "true"))
		}
		return nil, e.first
	}
	if e.then != nil {
		return nil, e.then
	}
	md, _ := metadata.FromIncomingContext(ctx)
	if !slices.Equal(md.Get(nodeHeader), []string{(durable.NodeID{2}).String()}) || !slices.Equal(md.Get(epochHeader), []string{"8"}) || req.IdempotencyKey != "once" {
		return nil, status.Error(codes.InvalidArgument, "untrusted metadata or altered request")
	}
	return &actor.Response{Payload: []byte("ok")}, nil
}

func TestForwardingPolicy(t *testing.T) {
	for _, tc := range []struct {
		name      string
		first     error
		retryable bool
		want      error
		calls     int32
	}{
		{"overload", status.Error(codes.ResourceExhausted, "Overloaded"), true, actor.ErrOverloaded, 1},
		{"transport limit", status.Error(codes.ResourceExhausted, "message too large"), true, actor.ErrUnavailable, 1},
		{"ambiguous", status.Error(codes.Unavailable, "lost reply"), false, actor.ErrUnavailable, 1},
		{"migration", status.Error(codes.Internal, "MigrationFailed"), true, actor.ErrMigration, 1},
		{"storage full", status.Error(codes.Internal, "StorageFull"), true, actor.ErrStorageFull, 1},
		{"migration after a lost reply", status.Error(codes.Unavailable, "lost reply"), true, actor.ErrUnavailable, 2},
		{"unknown peer failure", status.Error(codes.Internal, "other"), false, actor.ErrUnavailable, 1},
		{"replay", status.Error(codes.Unavailable, "lost reply"), true, nil, 2},
		{"reused IP", status.Error(codes.FailedPrecondition, "WrongNode"), false, nil, 2},
		{"epoch changed", status.Error(codes.FailedPrecondition, "ActorMoved"), false, nil, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			s := grpc.NewServer()
			defer s.Stop()
			end := &endpoint{first: tc.first}
			if tc.name == "migration after a lost reply" {
				end.then = status.Error(codes.Internal, "MigrationFailed")
			}
			pb.RegisterInternalActorServiceServer(s, end)
			go s.Serve(l)
			d := testDirectory{
				old:     durable.Peer{Node: durable.NodeID{1}, Address: l.Addr().String(), MaxSchema: 1},
				current: durable.Peer{Node: durable.NodeID{2}, Address: l.Addr().String(), MaxSchema: 2},
			}
			add := actor.Method{Retryable: tc.retryable, Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) { panic("local dispatch") }}
			reg := actor.Registry{"counter": {Methods: map[string]actor.Method{"add": add}}}
			r, err := New(t.Context(), d, nil, reg, insecure.NewCredentials(), time.Minute, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			key := actor.Key{Namespace: "counter", ID: "a"}
			r.mu.Lock()
			r.routes[key] = route{d.old, 7, time.Now()}
			r.mu.Unlock()
			ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(nodeHeader, "forged", epochHeader, "9"))
			got, err := r.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "add", IdempotencyKey: "once"})
			if !errors.Is(err, tc.want) || end.calls.Load() != tc.calls || err == nil && string(got.Payload) != "ok" {
				t.Fatalf("response %v, err %v, calls %d", got, err, end.calls.Load())
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			if tc.name == "reused IP" && (r.conns[d.old.Node] != nil || r.conns[d.current.Node] == nil) {
				t.Fatal("retired wrong connection")
			}
			if _, cached := r.routes[key]; tc.name == "ambiguous" && cached {
				t.Fatal("kept the route of a lost owner")
			}
		})
	}
}

type localDirectory struct{ testDirectory }

func (d localDirectory) Self() durable.Peer { return d.current }

type epochPublisher struct{ actor.Publisher }
type epochSession struct{ actor.Session }

func (epochSession) Epoch() uint64             { return 8 }
func (epochSession) AlarmGeneration() [16]byte { return [16]byte{} }
func (p epochPublisher) Acquire(ctx context.Context, key actor.Key, path string, maxSchema uint32) (actor.Session, actor.Head, error) {
	s, head, err := p.Publisher.Acquire(ctx, key, path, maxSchema)
	return epochSession{s}, head, err
}

func TestProxyCommitAndWireLimits(t *testing.T) {
	ctx := t.Context()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	d := testDirectory{current: durable.Peer{Node: durable.NodeID{2}, Address: l.Addr().String(), MaxSchema: 2}}
	var turns, attempts atomic.Int32
	large := bytes.Repeat([]byte("x"), 5<<20)
	add := actor.Method{Retryable: true, Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
		turns.Add(1)
		var n int
		err := turn.SQL.QueryRowContext(ctx, "UPDATE c SET n=n+1 RETURNING n").Scan(&n)
		if req.IdempotencyKey == "response" {
			return &actor.Response{Payload: large}, err
		}
		if req.IdempotencyKey == "request" && !bytes.Equal(req.Payload, large) {
			return nil, actor.ErrInvalid
		}
		return &actor.Response{Payload: []byte{byte(n)}}, err
	}}
	reg := actor.Registry{
		"counter": {Migrations: []string{"CREATE TABLE c(n); INSERT INTO c VALUES(0)"}, Methods: map[string]actor.Method{"add": add}},
		"broken":  {Migrations: []string{"SELECT missing"}, Methods: map[string]actor.Method{"add": add}},
	}
	m, err := actor.NewManager(reg, epochPublisher{actor.NewVolatile(64 << 20)}, actor.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for ns := range reg {
		if err := m.Warm(ctx, actor.Key{Namespace: ns, ID: "a"}); err != nil {
			t.Fatal(err)
		}
	}
	owner, err := New(ctx, localDirectory{d}, m, reg, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	server := owner.Server(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		if key := req.(*actor.Request).IdempotencyKey; key == "lost" || key == "http-lost" {
			switch attempts.Add(1) {
			case 1:
				if _, err := h(ctx, req); err != nil {
					return nil, err
				}
				return nil, status.Error(codes.Unavailable, "reply lost after commit")
			case 2:
				grpc.SetTrailer(ctx, metadata.Pairs("overloaded", "true"))
				return nil, status.Error(codes.ResourceExhausted, "Overloaded")
			}
		}
		return h(ctx, req)
	}))
	defer server.Stop()
	go server.Serve(l)
	proxy, err := New(ctx, d, m, reg, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	api := actor.Server{Manager: m, Route: proxy.Invoke}
	public := api.GRPC()
	defer public.Stop()
	ingress, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go public.Serve(ingress)
	conn, err := grpc.NewClient(ingress.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewActorServiceClient(conn)
	for i, key := range []string{"lost", "request", "response"} {
		req := &actor.Request{Namespace: "counter", ActorId: "a", Method: "add", IdempotencyKey: key}
		if key == "request" {
			req.Payload = large
		}
		if key == "lost" {
			_, err := client.Invoke(ctx, req)
			if status.Code(err) != codes.Aborted || attempts.Load() != 2 || turns.Load() != 1 {
				t.Fatalf("unknown commit: %v, attempts=%d turns=%d", err, attempts.Load(), turns.Load())
			}
		}
		want := []byte{byte(i + 1)}
		if key == "response" {
			want = large
		}
		for range 2 {
			res, err := client.Invoke(ctx, req, grpc.MaxCallRecvMsgSize(actor.DefaultMaxBytes))
			if err != nil || !bytes.Equal(res.Payload, want) || turns.Load() != int32(i+1) {
				t.Fatalf("%s: err=%v bytes=%d turns=%d", key, err, len(res.GetPayload()), turns.Load())
			}
		}
	}
	broken := &actor.Request{Namespace: "broken", ActorId: "a", Method: "add", IdempotencyKey: "once"}
	if _, err := client.Invoke(ctx, broken); status.Code(err) != codes.Internal || status.Convert(err).Message() != "schema migration failed" {
		t.Fatalf("migration failure: %v", err)
	}
	attempts.Store(0)
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/actors/counter/a/add", nil)
	r.Header.Set("Idempotency-Key", "http-lost")
	w := httptest.NewRecorder()
	api.HTTP().ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("X-Actor-Overloaded") != "" || turns.Load() != 4 || attempts.Load() != 2 {
		t.Fatalf("HTTP unknown outcome: status=%d turns=%d attempts=%d", w.Code, turns.Load(), attempts.Load())
	}
}

type staleDirectory struct {
	testDirectory
	observed int
	owned    bool
	draining bool
}

func (d *staleDirectory) Self() durable.Peer { return d.current }
func (d *staleDirectory) Owner(context.Context, actor.Key) (durable.NodeID, uint64, uint32, error) {
	if d.owned {
		return d.old.Node, 7, 1, nil
	}
	return durable.NodeID{}, 0, 0, nil
}
func (d *staleDirectory) Observe(context.Context, durable.NodeID) (durable.Peer, bool, error) {
	d.observed++
	peer := d.old
	peer.Draining = d.draining
	return peer, false, nil
}

func TestStoppedColdPeer(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l.Close()
	d := &staleDirectory{testDirectory: testDirectory{
		old:     durable.Peer{Node: durable.NodeID{1}, Address: l.Addr().String(), MaxSchema: 1},
		current: durable.Peer{Node: durable.NodeID{2}, Address: "local", MaxSchema: 1},
	}}
	// Not retryable: it moves on only because the stopped peer never got it.
	turns := 0
	add := actor.Method{Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
		turns++
		return &actor.Response{Payload: []byte("ok")}, nil
	}}
	reg := actor.Registry{"counter": {Methods: map[string]actor.Method{"add": add}}}
	m, err := actor.NewManager(reg, actor.NewVolatile(16<<20), actor.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	r, err := New(t.Context(), d, m, reg, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	key := actor.Key{Namespace: "counter", ID: "a"}
	for i := range 2 {
		d.draining = i == 1
		peers, _ := d.Discover(t.Context(), nil)
		for len(key.ID) < 128 && preferred(key, peers, 0, durable.NodeID{}).Node != d.old.Node {
			key.ID += "a"
		}
		if preferred(key, peers, 0, durable.NodeID{}).Node != d.old.Node {
			t.Fatal("no cold key preferred the stopped peer")
		}
		got, err := r.Invoke(t.Context(), &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "add", IdempotencyKey: "once"})
		r.mu.Lock()
		drained := r.peers[d.old.Node].Draining
		r.mu.Unlock()
		if err != nil || string(got.Payload) != "ok" || turns != i+1 || d.observed != i+1 || drained != d.draining {
			t.Fatalf("fallback: %v turns=%d observed=%d draining=%v", err, turns, d.observed, drained)
		}
		key.ID += "a"
	}
	d.owned = true
	if _, err := r.resolve(t.Context(), key, true, map[durable.NodeID]bool{d.old.Node: true}); !errors.Is(err, actor.ErrMoved) {
		t.Fatal("bypassed still-owned manifest", err)
	}
}

// The address of a dead pod may accept nothing and refuse nothing. A caller with the
// deadline of the Go client (4.5 s) must still get an answer from another peer.
func TestSilentColdPeer(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0") // never served
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	d := &staleDirectory{testDirectory: testDirectory{
		old:     durable.Peer{Node: durable.NodeID{1}, Address: l.Addr().String(), MaxSchema: 1},
		current: durable.Peer{Node: durable.NodeID{2}, Address: "local", MaxSchema: 1},
	}}
	add := actor.Method{Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
		return &actor.Response{}, nil
	}}
	reg := actor.Registry{"counter": {Methods: map[string]actor.Method{"add": add}}}
	m, err := actor.NewManager(reg, actor.NewVolatile(16<<20), actor.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	r, err := New(t.Context(), d, m, reg, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	peers, _ := d.Discover(t.Context(), nil)
	key := actor.Key{Namespace: "counter", ID: "a"}
	for len(key.ID) < 128 && preferred(key, peers, 0, durable.NodeID{}).Node != d.old.Node {
		key.ID += "a"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4500*time.Millisecond)
	defer cancel()
	if _, err := r.Invoke(ctx, &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: "add", IdempotencyKey: "once"}); err != nil || d.observed != 1 {
		t.Fatalf("err %v, observed %d", err, d.observed)
	}
}

// A peer that may have run a cold call is not a peer that never got it. Sending the
// call elsewhere could apply it twice.
func TestColdPlacementLostReply(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer()
	defer s.Stop()
	end := &lostReply{server: s}
	pb.RegisterInternalActorServiceServer(s, end)
	go s.Serve(l)
	d := &staleDirectory{testDirectory: testDirectory{
		old:     durable.Peer{Node: durable.NodeID{1}, Address: l.Addr().String(), MaxSchema: 1},
		current: durable.Peer{Node: durable.NodeID{2}, Address: "local", MaxSchema: 1, Cordoned: true},
	}}
	add := actor.Method{Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) { panic("local dispatch") }}
	r, err := New(t.Context(), d, nil, actor.Registry{"counter": {Methods: map[string]actor.Method{"add": add}}}, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	_, err = r.Invoke(t.Context(), &actor.Request{Namespace: "counter", ActorId: "a", Method: "add", IdempotencyKey: "once"})
	if !errors.Is(err, actor.ErrUnavailable) || end.calls.Load() != 1 || d.observed != 0 {
		t.Fatalf("err %v, calls %d, observed %d", err, end.calls.Load(), d.observed)
	}
}

// lostReply closes the connection with a call in progress.
type lostReply struct {
	pb.UnimplementedInternalActorServiceServer
	server *grpc.Server
	calls  atomic.Int32
}

func (e *lostReply) ForwardInvoke(ctx context.Context, _ *actor.Request) (*actor.Response, error) {
	e.calls.Add(1)
	go e.server.Stop()
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestPlacement(t *testing.T) {
	peers := map[durable.NodeID]durable.Peer{}
	for i := byte(1); i <= 4; i++ {
		id := durable.NodeID{i}
		peers[id] = durable.Peer{Node: id, Address: "peer", MaxSchema: uint32(i), Binary: string('a' + i), Draining: i == 4}
	}
	keys := make(map[durable.NodeID]bool)
	for i := range 100 {
		key := actor.Key{Namespace: "test", ID: string(rune(i))}
		p := preferred(key, peers, 2, durable.NodeID{})
		if !p.Equal(preferred(key, peers, 2, durable.NodeID{})) || p.MaxSchema < 2 || p.Draining {
			t.Fatal(p)
		}
		keys[p.Node] = true
		if preferred(key, peers, 1, durable.NodeID{1}).Node != (durable.NodeID{3}) {
			t.Fatal("did not prefer newer successor")
		}
	}
	if len(keys) != 2 || preferred(actor.Key{}, peers, 4, durable.NodeID{}).Address != "" {
		t.Fatal("placement did not respect capacity", keys)
	}
}

func TestResolveInvalidatesDepartedPeerRoute(t *testing.T) {
	d := &staleDirectory{testDirectory: testDirectory{
		old:     durable.Peer{Node: durable.NodeID{1}, Address: "127.0.0.1:1", MaxSchema: 1},
		current: durable.Peer{Node: durable.NodeID{2}, Address: "local", MaxSchema: 1},
	}}
	reg := actor.Registry{"counter": {Methods: map[string]actor.Method{"get": {ReadOnly: true}}}}
	m, err := actor.NewManager(reg, actor.NewVolatile(16<<20), actor.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	r, err := New(t.Context(), d, m, reg, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	key := actor.Key{Namespace: "counter", ID: "room"}
	r.mu.Lock()
	r.routes[key] = route{peer: d.old, epoch: 3, at: time.Now()}
	delete(r.peers, d.old.Node) // peer departed after pod deletion
	r.mu.Unlock()

	// Departed peer must NOT be returned from r.routes cache.
	got, err := r.resolve(t.Context(), key, false, nil)
	if err != nil {
		t.Fatalf("resolve after peer departure: %v", err)
	}
	if got.peer.Node == d.old.Node {
		t.Fatalf("resolve returned departed peer %v from stale cache", got.peer.Node)
	}
}

func TestProxyStreamHandshakeTimeout(t *testing.T) {
	// Accept TCP connections but never complete TLS/HTTP2 handshake to simulate
	// a blackholed/hung remote peer during ForwardStream subscription.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()

	d := &staleDirectory{testDirectory: testDirectory{
		old:     durable.Peer{Node: durable.NodeID{1}, Address: l.Addr().String(), MaxSchema: 1},
		current: durable.Peer{Node: durable.NodeID{2}, Address: "local", MaxSchema: 1},
	}}
	reg := actor.Registry{"chatroom": {Methods: map[string]actor.Method{"get": {ReadOnly: true}}}}
	m, err := actor.NewManager(reg, actor.NewVolatile(16<<20), actor.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	r, err := New(t.Context(), d, m, reg, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	r.streamHandshakeTimeout = 150 * time.Millisecond

	start := time.Now()
	_, err = r.proxy(t.Context(), &actor.Frame{Namespace: "chatroom", ActorId: "room", Type: "subscribe"}, route{peer: d.old, epoch: 1})
	elapsed := time.Since(start)
	if !errors.Is(err, actor.ErrUnavailable) {
		t.Fatalf("hung proxy handshake err = %v, want ErrUnavailable", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("hung proxy handshake took %v, expected fast timeout (~150ms)", elapsed)
	}
}
