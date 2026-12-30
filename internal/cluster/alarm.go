package cluster

import (
	"context"
	"fmt"
	"maps"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// OwnsAlarmShard reports whether this node scans the given alarm shard.
func (r *Router) OwnsAlarmShard(shard int) bool {
	if r.draining.Load() || !r.pub.Ready() {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	key := actor.Key{Namespace: "_do_alarms", ID: fmt.Sprintf("%02x", shard)}
	return preferredAlarmSystem(key, r.peers).Node == r.pub.Self().Node
}

// preferredAlarmSystem chooses a shard scanner among advertised peers whose
// namespace set is a superset of every other advertised peer's set. This keeps
// alarm scanning on a replica that knows every namespace in a rolling upgrade
// where older replicas advertise a smaller set, while legacy-only clusters keep
// the original all-peer rendezvous. If no advertised peer has a superset set,
// it falls back to the namespace-agnostic rendezvous rather than electing none.
func preferredAlarmSystem(key actor.Key, peers map[durable.NodeID]durable.Peer) durable.Peer {
	all := make(map[string]bool)
	for _, p := range peers {
		if !p.Draining && p.Address != "" {
			for ns := range p.Namespaces {
				all[ns] = true
			}
		}
	}
	// A peer covers every advertised namespace exactly when its count matches
	// the union's; ineligible peers are filtered by preferredSystem.
	complete := maps.Clone(peers)
	maps.DeleteFunc(complete, func(_ durable.NodeID, p durable.Peer) bool {
		return len(p.Namespaces) != len(all)
	})
	if p := preferredSystem(key, complete); p.Address != "" {
		return p
	}
	return preferredSystem(key, peers)
}

// OwnsGC reports whether this pod is the rendezvous owner for periodic GC.
func (r *Router) OwnsGC() bool {
	if r.draining.Load() || !r.pub.Ready() {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	key := actor.Key{Namespace: "_do_gc", ID: "default"}
	return preferredSystem(key, r.peers).Node == r.pub.Self().Node
}

// DispatchAlarm delivers the alarm that hint describes on the node that owns key.
func (r *Router) DispatchAlarm(ctx context.Context, key actor.Key, hint string) error {
	if !r.pub.Ready() || r.draining.Load() {
		return actor.ErrMoved
	}
	target, err := r.resolve(ctx, key, true, nil)
	if err != nil {
		return err
	}
	if target.peer.Node == r.pub.Self().Node {
		if r.rejectsLocalCold(target.epoch) {
			return actor.ErrMoved
		}
		return r.deliverAlarm(ctx, key, target.epoch, hint)
	}
	client, release, err := r.Borrow(target.peer)
	if err != nil {
		return err
	}
	defer release()
	_, err = client.TriggerAlarm(r.outgoing(ctx, target), &pb.AlarmRequest{Namespace: key.Namespace, ActorId: key.ID, Hint: hint})
	return err
}

func (r *Router) deliverAlarm(ctx context.Context, key actor.Key, epoch uint64, hint string) error {
	current, err := r.localEpoch(ctx, key, epoch)
	if err != nil {
		return err
	}
	return r.manager.Cluster(seal.Token{}).TriggerAlarm(ctx, key, current, hint)
}

// TriggerAlarm serves an alarm that a peer dispatched to this node.
func (r *Router) TriggerAlarm(ctx context.Context, req *pb.AlarmRequest) (*actor.Response, error) {
	epoch, err := r.admit(ctx)
	if err != nil {
		return nil, err
	}
	key := actor.Key{Namespace: req.Namespace, ID: req.ActorId}
	if err := r.deliverAlarm(r.tel.Incoming(ctx), key, epoch, req.Hint); err != nil {
		return nil, status.Error(codes.Aborted, "alarm not confirmed")
	}
	r.tel.Alarms.WithLabelValues("peer").Inc()
	return &actor.Response{}, nil
}
