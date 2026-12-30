package cluster

import (
	"context"
	"fmt"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func customReg(ordersMigs, billingMigs []string) actor.Registry {
	noop := actor.Method{ReadOnly: true, Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
		return &actor.Response{Payload: []byte("ok")}, nil
	}}
	reg := actor.Registry{}
	if ordersMigs != nil {
		reg["orders"] = actor.Definition{Migrations: ordersMigs, Methods: map[string]actor.Method{"get": noop}, Streams: &actor.StreamConfig{}}
	}
	if billingMigs != nil {
		reg["billing"] = actor.Definition{Migrations: billingMigs, Methods: map[string]actor.Method{"get": noop}, Streams: &actor.StreamConfig{}}
	}
	return reg
}

type schemaDir struct {
	self    durable.Peer
	peers   map[durable.NodeID]durable.Peer
	owner   durable.NodeID
	epoch   uint64
	schema  uint32
	expired bool
}

func (d *schemaDir) Self() durable.Peer { return d.self.Clone() }
func (d *schemaDir) Ready() bool        { return true }
func (d *schemaDir) Discover(context.Context, map[durable.NodeID]durable.Peer) (map[durable.NodeID]durable.Peer, error) {
	out := make(map[durable.NodeID]durable.Peer, len(d.peers))
	for id, p := range d.peers {
		out[id] = p.Clone()
	}
	return out, nil
}
func (d *schemaDir) Owner(context.Context, actor.Key) (durable.NodeID, uint64, uint32, error) {
	return d.owner, d.epoch, d.schema, nil
}
func (d *schemaDir) Observe(_ context.Context, id durable.NodeID) (durable.Peer, bool, error) {
	return d.peers[id].Clone(), d.expired, nil
}
func (d *schemaDir) AnnounceDrain(context.Context, bool) error { return nil }
func (d *schemaDir) AnnounceCordon(context.Context) error      { return nil }

func TestNamespaceSchemaRoutingAndSystemRendezvous(t *testing.T) {
	ordersV1 := []string{"CREATE TABLE orders(id TEXT PRIMARY KEY)"}
	ordersV2 := []string{ordersV1[0], "ALTER TABLE orders ADD COLUMN total INTEGER NOT NULL DEFAULT 0"}
	ordersDiv := []string{ordersV1[0], "ALTER TABLE orders ADD COLUMN note TEXT NOT NULL DEFAULT ''"}
	billingV1 := []string{"CREATE TABLE billing(id TEXT PRIMARY KEY)"}
	billingV2 := []string{billingV1[0], "ALTER TABLE billing ADD COLUMN cents INTEGER NOT NULL DEFAULT 0"}

	regA := customReg(ordersV1, billingV1)
	regB := customReg(ordersV2, billingV1)
	regDiv := customReg(ordersDiv, billingV2)
	regOnlyOrders := customReg(ordersV2, nil)

	idA, idB, idDiv, idOnly, idLegacy := durable.NodeID{1}, durable.NodeID{2}, durable.NodeID{3}, durable.NodeID{4}, durable.NodeID{5}
	pA := durable.Peer{Node: idA, Address: "a:7000", MaxSchema: 1, Binary: "v1", Namespaces: durable.RegistrySchemas(regA)}
	pB := durable.Peer{Node: idB, Address: "b:7000", MaxSchema: 2, Binary: "v2", Namespaces: durable.RegistrySchemas(regB)}
	pDiv := durable.Peer{Node: idDiv, Address: "d:7000", MaxSchema: 2, Binary: "v2", Namespaces: durable.RegistrySchemas(regDiv)}
	pOnly := durable.Peer{Node: idOnly, Address: "o:7000", MaxSchema: 2, Binary: "v2", Namespaces: durable.RegistrySchemas(regOnlyOrders)}
	pLegacy := durable.Peer{Node: idLegacy, Address: "l:7000", MaxSchema: 1, Binary: "v1"}

	peers := map[durable.NodeID]durable.Peer{idA: pA, idB: pB, idDiv: pDiv, idOnly: pOnly, idLegacy: pLegacy}
	dir := &schemaDir{self: pB, peers: peers}
	r, err := New(t.Context(), dir, nil, regB, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// Migrated orders v2 must only select pB or pOnly (not pA v1, not pDiv divergent, not pLegacy v1).
	for range 20 {
		p := preferredForActor(actor.Key{Namespace: "orders", ID: "o1"}, peers, 2, r.schemas["orders"], durable.NodeID{}, nil)
		if p.Node != idB && p.Node != idOnly {
			t.Fatalf("orders v2 selected incompatible peer %s", p.Address)
		}
	}

	// Billing v1 must exclude pOnly because it does not advertise the namespace.
	pOnlyMap := map[durable.NodeID]durable.Peer{idOnly: pOnly}
	if p := preferredForActor(actor.Key{Namespace: "billing", ID: "b1"}, pOnlyMap, 1, r.schemas["billing"], durable.NodeID{}, nil); p.Address != "" {
		t.Fatalf("absent billing namespace should not select %s", p.Address)
	}

	// Divergent orders v2 peer must be rejected even at schema 1.
	divMap := map[durable.NodeID]durable.Peer{idDiv: pDiv}
	if p := preferredForActor(actor.Key{Namespace: "orders", ID: "o1"}, divMap, 1, r.schemas["orders"], durable.NodeID{}, nil); p.Address != "" {
		t.Fatalf("divergent orders peer should not be selected: %s", p.Address)
	}

	// Legacy peer (no Namespaces) supports schema 1, rejects schema 2.
	legacyMap := map[durable.NodeID]durable.Peer{idLegacy: pLegacy}
	if p := preferredForActor(actor.Key{Namespace: "orders", ID: "o1"}, legacyMap, 1, r.schemas["orders"], durable.NodeID{}, nil); p.Node != idLegacy {
		t.Fatal("legacy peer with MaxSchema=1 should serve schema 1")
	}
	if p := preferredForActor(actor.Key{Namespace: "orders", ID: "o1"}, legacyMap, 2, r.schemas["orders"], durable.NodeID{}, nil); p.Address != "" {
		t.Fatal("legacy peer with MaxSchema=1 must not serve schema 2")
	}

	// Every alarm shard must elect a peer that knows all advertised namespaces,
	// falling back to the plain rendezvous when no peer does.
	pBilling := durable.Peer{Node: durable.NodeID{6}, Address: "i:7000", Namespaces: durable.RegistrySchemas(customReg(nil, billingV1))}
	pDraining := pB
	pDraining.Draining = true
	for _, tc := range []struct {
		name  string
		peers map[durable.NodeID]durable.Peer
		want  []durable.NodeID
	}{
		{"mixed", peers, []durable.NodeID{idA, idB, idDiv}},
		{"legacy only", legacyMap, []durable.NodeID{idLegacy}},
		{"no full coverage", map[durable.NodeID]durable.Peer{idOnly: pOnly, pBilling.Node: pBilling}, []durable.NodeID{idOnly, pBilling.Node}},
		{"draining full coverage", map[durable.NodeID]durable.Peer{idB: pDraining, idOnly: pOnly, idLegacy: pLegacy}, []durable.NodeID{idOnly}},
	} {
		for shard := range 256 {
			key := actor.Key{Namespace: "_do_alarms", ID: fmt.Sprintf("%02x", shard)}
			if got := preferredAlarmSystem(key, tc.peers).Node; !slices.Contains(tc.want, got) {
				t.Fatalf("%s: alarm shard %s elected %s, want one of %v", tc.name, key.ID, got, tc.want)
			}
		}
	}
	if preferredSystem(actor.Key{Namespace: "_do_gc", ID: "default"}, peers).Address == "" {
		t.Fatal("expected a GC owner")
	}

	// ForwardInvoke and ForwardStream must reject absent namespaces with FailedPrecondition/ActorMoved.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	onlyDir := &schemaDir{self: durable.Peer{Node: idOnly, Address: ln.Addr().String(), MaxSchema: 2, Namespaces: pOnly.Namespaces}, peers: peers}
	mOnly, err := actor.NewManager(regOnlyOrders, actor.NewVolatile(4<<20), actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer mOnly.Close()
	rOnly, err := New(t.Context(), onlyDir, mOnly, regOnlyOrders, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rOnly.Close()
	pb.RegisterInternalActorServiceServer(srv, rOnly)
	go srv.Serve(ln)
	defer srv.Stop()

	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewInternalActorServiceClient(conn)
	mdCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(nodeHeader, idOnly.String(), hopsHeader, "1"))

	if _, err := client.ForwardInvoke(mdCtx, &actor.Request{Namespace: "billing", ActorId: "b1", Method: "get"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ForwardInvoke absent namespace: got %v, want FailedPrecondition", err)
	}
	stream, err := client.ForwardStream(mdCtx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&actor.Frame{Namespace: "billing", ActorId: "b1", Type: "subscribe"}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ForwardStream absent namespace: got %v, want FailedPrecondition", err)
	}
}

func TestNamespaceRollbackHandoff(t *testing.T) {
	ordersV1 := []string{"CREATE TABLE orders(id TEXT PRIMARY KEY)"}
	ordersV2 := []string{ordersV1[0], "ALTER TABLE orders ADD COLUMN total INTEGER NOT NULL DEFAULT 0"}
	regV1 := customReg(ordersV1, nil)
	regV2 := customReg(ordersV2, nil)

	idV1, idV2 := durable.NodeID{1}, durable.NodeID{2}
	pV1 := durable.Peer{Node: idV1, Address: "v1:7000", MaxSchema: 1, Binary: "v1", Namespaces: durable.RegistrySchemas(regV1)}
	pV2 := durable.Peer{Node: idV2, Address: "v2:7000", MaxSchema: 2, Binary: "v2", Namespaces: durable.RegistrySchemas(regV2)}

	key := actor.Key{Namespace: "orders", ID: "o1"}
	dir := &schemaDir{self: pV2, peers: map[durable.NodeID]durable.Peer{idV1: pV1, idV2: pV2}, owner: durable.NodeID{}, schema: 1}
	r, err := New(t.Context(), dir, nil, regV2, insecure.NewCredentials(), time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// Case 1: unmigrated schema-1 actor on draining v2 falls back to committed schema 1 and hands off to v1 peer.
	var handedOffTo []durable.NodeID
	r.Borrow = func(p durable.Peer) (pb.InternalActorServiceClient, func(), error) {
		handedOffTo = append(handedOffTo, p.Node)
		return nil, func() {}, status.Error(codes.Aborted, "stop")
	}
	r.handoff(t.Context(), pV2, key)
	if len(handedOffTo) != 1 || handedOffTo[0] != idV1 {
		t.Fatalf("schema-1 rollback handoff targets = %v, want [%v]", handedOffTo, idV1)
	}

	// Case 2: migrated schema-2 actor must refuse v1 peer.
	dir.schema = 2
	handedOffTo = nil
	r.handoff(t.Context(), pV2, key)
	if len(handedOffTo) != 0 {
		t.Fatalf("schema-2 actor should not hand off to v1 peer, got %v", handedOffTo)
	}
}
