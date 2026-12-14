package cluster

import (
	"testing"

	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

type alarmDirectory struct {
	testDirectory
	self durable.Peer
}

func (d alarmDirectory) Self() durable.Peer { return d.self }

func TestAlarmShardsReassignOnlyLostOwner(t *testing.T) {
	peers := map[store.ID]durable.Peer{}
	var fleet []*Router
	for i := range 3 {
		p := durable.Peer{Node: store.ID{byte(i + 1)}, Address: "peer"}
		peers[p.Node] = p
		fleet = append(fleet, &Router{pub: alarmDirectory{self: p}, peers: peers})
	}
	owners := func() [16]*Router {
		var result [16]*Router
		for shard := range result {
			for _, r := range fleet {
				if r.OwnsAlarmShard(shard) {
					if result[shard] != nil {
						t.Fatal("two scanners", shard)
					}
					result[shard] = r
				}
			}
			if result[shard] == nil {
				t.Fatal("unowned", shard)
			}
		}
		return result
	}
	before := owners()
	victim := before[0]
	victim.draining.Store(true)
	peer := victim.pub.Self()
	peer.Draining = true
	peers[peer.Node] = peer
	after := owners()
	for shard, r := range after {
		if r == victim || before[shard] != victim && r != before[shard] {
			t.Fatal("incorrect handoff", shard)
		}
	}
	delete(peers, peer.Node)
	if owners() != after {
		t.Fatal("changed placement after draining peer disappeared")
	}
}
