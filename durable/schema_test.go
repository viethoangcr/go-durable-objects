package durable

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

func TestRegistrySchemasAndCompatibility(t *testing.T) {
	regV1 := actor.Registry{
		"orders":  {Migrations: []string{"CREATE TABLE orders(id TEXT PRIMARY KEY)"}},
		"billing": {Migrations: nil},
	}
	regV2 := actor.Registry{
		"orders": {Migrations: []string{
			"CREATE TABLE orders(id TEXT PRIMARY KEY)",
			"ALTER TABLE orders ADD COLUMN total INTEGER NOT NULL DEFAULT 0",
		}},
		"billing": {Migrations: []string{"CREATE TABLE invoices(id TEXT PRIMARY KEY)"}},
	}
	regDivergent := actor.Registry{
		"orders": {Migrations: []string{
			"CREATE TABLE orders(id TEXT PRIMARY KEY)",
			"ALTER TABLE orders ADD COLUMN note TEXT NOT NULL DEFAULT ''",
		}},
	}

	s1 := RegistrySchemas(regV1)
	s2 := RegistrySchemas(regV2)
	sDiv := RegistrySchemas(regDivergent)

	// Deterministic across calls.
	if !s1["orders"].Equal(RegistrySchemas(regV1)["orders"]) {
		t.Fatal("RegistrySchemas is not deterministic")
	}
	if s1["billing"].MaxSchema != 0 || len(s1["billing"].History) != 0 {
		t.Fatalf("empty migrations = %+v, want {MaxSchema:0 History:nil}", s1["billing"])
	}
	if maxSchemaAcross(s2) != 2 {
		t.Fatalf("maxSchemaAcross = %d, want 2", maxSchemaAcross(s2))
	}

	// Append-only upgrade compatibility.
	if !s2["orders"].CompatibleWith(1, s1["orders"]) {
		t.Fatal("expected v2 orders to be compatible with v1 orders at schema 1")
	}
	if !s1["orders"].CompatibleWith(1, s2["orders"]) {
		t.Fatal("expected v1 orders to be compatible with v2 orders at schema 1")
	}
	if s1["orders"].CompatibleWith(2, s2["orders"]) {
		t.Fatal("expected v1 orders to reject required schema 2")
	}

	// Divergent histories must be rejected even at schema 1.
	if sDiv["orders"].CompatibleWith(1, s2["orders"]) {
		t.Fatal("expected divergent orders history to be rejected")
	}
	if s2["orders"].CompatibleWith(2, sDiv["orders"]) {
		t.Fatal("expected divergent orders history to be rejected at schema 2")
	}

	// Absent vs present namespace on Peer.
	pV1 := Peer{Address: "127.0.0.1:7000", MaxSchema: 1, Namespaces: s1}
	pOnlyOrders := Peer{Address: "127.0.0.1:7001", MaxSchema: 2, Namespaces: sDiv}
	pLegacy := Peer{Address: "127.0.0.1:7002", MaxSchema: 1}

	if !pV1.SupportsNamespace("billing", 0, s1["billing"]) {
		t.Fatal("expected billing (0 migrations) to be supported when present in Namespaces")
	}
	if pOnlyOrders.SupportsNamespace("billing", 0, s1["billing"]) {
		t.Fatal("expected absent billing namespace to be rejected when Namespaces is populated")
	}
	if !pLegacy.SupportsNamespace("orders", 1, s1["orders"]) {
		t.Fatal("expected legacy peer with MaxSchema=1 to support schema 1")
	}
	if pLegacy.SupportsNamespace("orders", 2, s2["orders"]) {
		t.Fatal("expected legacy peer with MaxSchema=1 to reject schema 2")
	}
	if v, ok := pOnlyOrders.SchemaFor("billing"); ok || v != 0 {
		t.Fatalf("SchemaFor absent = (%d, %v), want (0, false)", v, ok)
	}
	if v, ok := pLegacy.SchemaFor("anything"); !ok || v != 1 {
		t.Fatalf("SchemaFor legacy = (%d, %v), want (1, true)", v, ok)
	}

	// Equal, IsZero, Clone.
	if !(Peer{}).IsZero() || pV1.IsZero() {
		t.Fatal("Peer.IsZero mismatch")
	}
	cloned := pV1.Clone()
	if !cloned.Equal(pV1) {
		t.Fatal("cloned Peer should equal original")
	}
	cloned.Namespaces["orders"].History[0] = "mutated"
	if cloned.Equal(pV1) {
		t.Fatal("mutating cloned History should not match original")
	}
}

func TestLeaseHeartbeatSchemaValidationAndSizeLimit(t *testing.T) {
	st := storetest.New(time.Now)
	id := store.NewID()
	bad := heartbeat{
		Peer: Peer{
			Node:      id,
			Address:   "127.0.0.1:7000",
			MaxSchema: 2,
			Namespaces: map[string]NamespaceSchema{
				"orders": {MaxSchema: 2, History: []string{"only-one"}},
			},
		},
		Sequence:   1,
		Transition: store.NewID(),
	}
	raw, err := json.Marshal(bad)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.PutIfAbsent(t.Context(), store.NodeKey(id), raw); err != nil {
		t.Fatal(err)
	}
	if _, err := readBeat(t.Context(), st, id); err == nil {
		t.Fatal("expected malformed namespace history in heartbeat to be rejected")
	}

	// Oversized heartbeat must fail fast before writing.
	huge := make(map[string]NamespaceSchema, 400)
	for i := range 400 {
		huge[fmt.Sprintf("namespace-%04d-with-extra-name", i)] = NamespaceSchema{
			MaxSchema: 2,
			History:   []string{"0123456789abcdef", "fedcba9876543210"},
		}
	}
	l := lease{
		store: st,
		ttl:   15 * time.Second,
		self:  Peer{Address: "127.0.0.1:7000", Namespaces: huge},
	}
	if err := l.start(t.Context()); err == nil {
		t.Fatal("expected oversized heartbeat to fail lease.start")
	}
}
