package durable

import (
	"context"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
)

// clusterOps are the operations that routing between nodes needs.
type clusterOps struct{ p *Publisher }

// Cluster is for this module's own router. It has no compatibility promise, and
// other modules cannot call it directly.
func (p *Publisher) Cluster(seal.Token) clusterOps { return clusterOps{p} }

// Self returns this boot's published peer record.
func (o clusterOps) Self() Peer { return o.p.Self() }

// Ready reports whether the lease has enough time left for new work.
func (o clusterOps) Ready() bool { return o.p.Ready() }

// Discover lists the peers that can receive actors. Pass its last result.
func (o clusterOps) Discover(ctx context.Context, previous map[NodeID]Peer) (map[NodeID]Peer, error) {
	return o.p.discover(ctx, previous)
}

// Owner returns the owner, epoch and committed schema of key.
func (o clusterOps) Owner(ctx context.Context, key actor.Key) (NodeID, uint64, uint32, error) {
	return o.p.owner(ctx, key)
}

// Observe reads a peer heartbeat and reports whether it is currently live.
func (o clusterOps) Observe(ctx context.Context, id NodeID) (Peer, bool, error) {
	return o.p.observe(ctx, id)
}

// AnnounceDrain tells peers that this boot drains or, if stopped, has drained.
func (o clusterOps) AnnounceDrain(ctx context.Context, stopped bool) error {
	return o.p.announceDrain(ctx, stopped)
}

// AnnounceCordon excludes this boot from cold placements.
func (o clusterOps) AnnounceCordon(ctx context.Context) error { return o.p.announceCordon(ctx) }

// SetGCRouter installs what decides which node deletes what.
func (o clusterOps) SetGCRouter(r gcRouter) { o.p.setGCRouter(r) }

// RunAlarms is Publisher.RunAlarms with delivery to the owners of the actors.
func (o clusterOps) RunAlarms(ctx context.Context, m *actor.Manager, registry actor.Registry, router alarmRouter) {
	o.p.runAlarms(ctx, m, registry, router)
}

// NotifyAlarmShard wakes this node's scanner for shard before earliestDue.
func (o clusterOps) NotifyAlarmShard(shard int, earliestDue time.Time) {
	o.p.alarmScan.noteNotify(shard, earliestDue)
}
