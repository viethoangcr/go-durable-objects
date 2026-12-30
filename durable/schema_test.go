package durable

import (
	"encoding/json/v2"
	"fmt"
	"math"
	"strings"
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

	// Malformed namespace schemas with a nonzero max version and no history
	// must not bypass history comparison.
	bad := NamespaceSchema{MaxSchema: 2}
	if bad.valid() {
		t.Fatal("empty history with MaxSchema=2 must be invalid")
	}
	if bad.CompatibleWith(1, s2["orders"]) {
		t.Fatal("invalid namespace schema must not be compatible")
	}
	if s2["orders"].CompatibleWith(1, bad) {
		t.Fatal("invalid expected namespace schema must not be compatible")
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

func TestMigrationDigest(t *testing.T) {
	digest := func(sql string) string {
		return RegistrySchemas(actor.Registry{"orders": {Migrations: []string{sql}}})["orders"].Digests[0]
	}
	// Digests are stored in buckets. If this fails, restore canonicalMigration.
	const table = "CREATE TABLE t(id TEXT NOT NULL, note TEXT DEFAULT 'a  b')"
	if got := digest(table); got != "ccf3343f8503f854" {
		t.Fatalf("stored digest changed: %s", got)
	}
	for name, sql := range map[string]string{
		"spacing":            "CREATE  TABLE t (\n\tid TEXT NOT NULL,\n\tnote TEXT DEFAULT 'a  b'\n)",
		"CRLF":               "CREATE TABLE t(\r\n  id TEXT NOT NULL,\r\n  note TEXT DEFAULT 'a  b')\r\n",
		"comments":           "-- orders; it's fine\nCREATE TABLE t(id /* key */ TEXT NOT NULL, note TEXT DEFAULT 'a  b') -- end",
		"trailing semicolon": table + " ;\n",
	} {
		if digest(sql) != digest(table) {
			t.Errorf("%s changed the digest", name)
		}
	}
	for name, pair := range map[string][2]string{
		"string contents":       {table, "CREATE TABLE t(id TEXT NOT NULL, note TEXT DEFAULT 'a b')"},
		"constraint removed":    {table, "CREATE TABLE t(id TEXT, note TEXT DEFAULT 'a  b')"},
		"constraint in comment": {table, "CREATE TABLE t(id TEXT /* NOT NULL */, note TEXT DEFAULT 'a  b')"},
		"keyword case":          {table, "create TABLE t(id TEXT NOT NULL, note TEXT DEFAULT 'a  b')"},
		// SQLite reads comments inside a type: the second column stores text.
		"comment in a type": {"CREATE TABLE t(n DECIMAL (10,2))", "CREATE TABLE t(n DECIMAL /* character count */ (10,2))"},
		"operator spacing":  {"UPDATE t SET n=1", "UPDATE t SET n = 1"},
		// SQLite keeps this text, so spacing that is dropped elsewhere counts.
		"SELECT":                {"CREATE TABLE t AS SELECT max(1,2)", "CREATE TABLE t AS SELECT max(1, 2)"},
		"VIRTUAL":               {"CREATE VIRTUAL TABLE t USING fts5(a,b)", "CREATE VIRTUAL TABLE t USING fts5(a, b)"},
		"parameter":             {"INSERT INTO t VALUES(:a,1)", "INSERT INTO t VALUES(:a, 1)"},
		"bracket quote":         {"ALTER TABLE t ADD COLUMN [a  b]", "ALTER TABLE t ADD COLUMN [a b]"},
		"comment marker quoted": {"INSERT INTO t VALUES('--a')", "INSERT INTO t VALUES('--b')"},
		"joined words":          {"ALTER TABLE t ADD COLUMN a b", "ALTER TABLE t ADD COLUMN ab"},
	} {
		if digest(pair[0]) == digest(pair[1]) {
			t.Errorf("%s: digests are equal", name)
		}
	}
}

// Servers from before Digests advertise and compare only History, which hashes
// the exact text. Requests between them and newer servers must keep working.
func TestDigestsKeepOlderPeersCompatible(t *testing.T) {
	schema := func(sql string) NamespaceSchema {
		return RegistrySchemas(actor.Registry{"orders": {Migrations: []string{sql}}})["orders"]
	}
	const sql = "CREATE TABLE orders(id TEXT PRIMARY KEY, note TEXT)"
	now, reformatted, edited := schema(sql), schema(sql+";\n"), schema("CREATE TABLE orders(id TEXT PRIMARY KEY)")
	old := NamespaceSchema{MaxSchema: 1, History: []string{"ebf317daa618a872"}}
	if !now.CompatibleWith(1, old) || !old.CompatibleWith(1, now) {
		t.Fatalf("incompatible with a peer without digests: %v", now.History)
	}
	if !now.CompatibleWith(1, reformatted) || !reformatted.CompatibleWith(1, now) {
		t.Fatal("formatting separates current peers")
	}
	if now.CompatibleWith(1, edited) || old.CompatibleWith(1, edited) || edited.CompatibleWith(1, old) {
		t.Fatal("edited migration accepted")
	}
	if bad := (NamespaceSchema{MaxSchema: 1, History: now.History, Digests: []string{"a", "b"}}); bad.CompatibleWith(1, now) {
		t.Fatal("malformed digests accepted")
	}

	// A later release advertises only digests. Without a common form there is
	// nothing to compare, which must not count as a match.
	digests := func(s NamespaceSchema) NamespaceSchema { s.History = nil; return s }
	if !digests(now).CompatibleWith(1, now) || !now.CompatibleWith(1, digests(now)) {
		t.Fatal("incompatible with a peer that sends only digests")
	}
	if digests(edited).CompatibleWith(1, now) || digests(now).CompatibleWith(1, old) || old.CompatibleWith(1, digests(now)) {
		t.Fatal("different or unknown history accepted")
	}
}

func TestLeaseHeartbeatSchemaValidationAndSizeLimit(t *testing.T) {
	st := storetest.New(time.Now)
	huge := make(map[string]NamespaceSchema, 400)
	for i := range 400 {
		huge[fmt.Sprintf("namespace-%04d-with-extra-name", i)] = NamespaceSchema{
			MaxSchema: 2,
			History:   []string{"0123456789abcdef", "fedcba9876543210"},
		}
	}
	for _, tc := range []struct {
		name       string
		namespaces map[string]NamespaceSchema
		want       string
	}{
		{"short history", map[string]NamespaceSchema{"orders": {MaxSchema: 2, History: []string{"only-one"}}}, "invalid owner namespace schema"},
		{"empty history", map[string]NamespaceSchema{"orders": {MaxSchema: 2}}, "invalid owner namespace schema"},
		{"oversized", huge, "owner heartbeat exceeds 16 KiB limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rejectBeat(t, st, tc.namespaces, tc.want)
		})
	}
}

func rejectBeat(t *testing.T, st store.Store, namespaces map[string]NamespaceSchema, want string) {
	t.Helper()
	id := store.NewID()
	raw, err := json.Marshal(heartbeat{
		Peer:     Peer{Node: NodeID(id), Address: "127.0.0.1:7000", MaxSchema: 2, Namespaces: namespaces},
		Sequence: 1, Transition: store.NewID(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.PutIfAbsent(t.Context(), store.NodeKey(id), raw); err != nil {
		t.Fatal(err)
	}
	if _, err := readBeat(t.Context(), st, id); err == nil || err.Error() != want {
		t.Fatalf("readBeat error = %v, want %q", err, want)
	}
}

func TestLeaseStartReservesHeartbeatSequenceGrowth(t *testing.T) {
	peer := Peer{Address: "127.0.0.1:7000"}
	raw, err := json.Marshal(heartbeat{Peer: peer, Sequence: math.MaxUint64})
	if err != nil {
		t.Fatal(err)
	}
	peer.Binary = strings.Repeat("x", maxHeartbeatBytes-len(raw))

	fits := lease{store: storetest.New(time.Now), ttl: 15 * time.Second, self: peer}
	if err := fits.start(t.Context()); err != nil {
		t.Fatalf("heartbeat at the limit with the largest sequence: %v", err)
	}
	fits.cancel()
	<-fits.done

	// Fits at sequence 1, but would outgrow the limit on a later renewal.
	peer.Binary += "x"
	grows := lease{store: storetest.New(time.Now), ttl: 15 * time.Second, self: peer}
	if err := grows.start(t.Context()); err == nil {
		grows.cancel()
		<-grows.done
		t.Fatal("expected heartbeat without room for sequence growth to fail lease.start")
	}

	peer.Binary = ""
	peer.Namespaces = RegistrySchemas(actor.Registry{
		"orders": {Migrations: make([]string, 500)}, "users": {Migrations: make([]string, 2)},
	})
	long := lease{store: storetest.New(time.Now), ttl: 15 * time.Second, self: peer}
	if err := long.start(t.Context()); err == nil || !strings.Contains(err.Error(), `"orders" has the most migrations: 500`) {
		t.Fatalf("error does not name the longest history: %v", err)
	}
}
