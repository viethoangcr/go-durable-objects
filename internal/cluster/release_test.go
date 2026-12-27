package cluster

import (
	"testing"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestCompareRelease(t *testing.T) {
	// Each label ranks above every label before it.
	order := []string{
		"", "20261226-01", "20261227-01", "a1b2c3d", "dev",
		"v0.9.0", "0.10.0-rc.1", "v0.10.0-rc.2", "v0.10.0", "1.0.0", "v2", "10",
	}
	for i, a := range order {
		for j, b := range order {
			got := compareRelease(a, b)
			if got < 0 != (i < j) || got > 0 != (i > j) {
				t.Errorf("compareRelease(%q, %q) = %d", a, b, got)
			}
		}
	}
	for _, same := range [][2]string{{"v1.2.3", "1.2.3"}, {"v1.2.3+a", "v1.2.3+b"}, {"v1", "v1.0.0"}} {
		if got := compareRelease(same[0], same[1]); got != 0 {
			t.Errorf("compareRelease(%q, %q) = %d, want 0", same[0], same[1], got)
		}
	}
}

func TestHandoffPrefersNewerRelease(t *testing.T) {
	self := store.ID{1}
	peer := func(id byte, release string, schema uint32) durable.Peer {
		return durable.Peer{Node: store.ID{id}, Address: "peer", MaxSchema: schema, Binary: release}
	}
	for _, tc := range []struct {
		name  string
		peers []durable.Peer
		want  byte
	}{
		{"ten is newer than nine", []durable.Peer{peer(2, "v0.9.0", 1), peer(3, "v0.10.0", 1)}, 3},
		{"release beats candidate", []durable.Peer{peer(2, "v0.10.0", 1), peer(3, "v0.10.0-rc.1", 1)}, 2},
		{"release beats schema", []durable.Peer{peer(2, "v0.10.0", 1), peer(3, "v0.9.0", 2)}, 2},
		{"equal releases use schema", []durable.Peer{peer(2, "v1.0.0+a", 2), peer(3, "v1.0.0+b", 1)}, 2},
		{"mixed labels", []durable.Peer{peer(2, "dev", 1), peer(3, "v0.9.0", 1), peer(4, "20261227-01", 1), peer(5, "v0.10.0", 1)}, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i := range 64 { // vary the hash and the map order
				peers := map[store.ID]durable.Peer{self: peer(1, "v99.0.0", 9)}
				for _, p := range tc.peers {
					peers[p.Node] = p
				}
				key := actor.Key{Namespace: "test", ID: string(rune('a' + i))}
				if got := preferred(key, peers, 1, self); got.Node != (store.ID{tc.want}) {
					t.Fatalf("%s: chose %q", key.ID, got.Binary)
				}
			}
		})
	}
}
