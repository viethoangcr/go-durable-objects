package cluster

import (
	"context"
	"fmt"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (r *Router) OwnsAlarmShard(shard int) bool {
	if r.draining.Load() || !r.pub.Ready() {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	key := actor.Key{Namespace: "_do_alarms", ID: fmt.Sprintf("%02x", shard)}
	return preferred(key, r.peers, 0, store.ID{}).Node == r.pub.Self().Node
}

// OwnsGC reports whether this pod is the rendezvous owner for periodic GC.
func (r *Router) OwnsGC() bool {
	if r.draining.Load() || !r.pub.Ready() {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	key := actor.Key{Namespace: "_do_gc", ID: "default"}
	return preferred(key, r.peers, 0, store.ID{}).Node == r.pub.Self().Node
}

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
	_, err = client.TriggerAlarm(outgoing(ctx, target), &pb.AlarmRequest{Namespace: key.Namespace, ActorId: key.ID, Hint: hint})
	return err
}

func (r *Router) deliverAlarm(ctx context.Context, key actor.Key, epoch uint64, hint string) error {
	current, err := r.localEpoch(ctx, key, epoch)
	if err != nil {
		return err
	}
	return r.manager.TriggerAlarm(ctx, key, current, hint)
}

func (r *Router) TriggerAlarm(ctx context.Context, req *pb.AlarmRequest) (*actor.Response, error) {
	epoch, err := r.admit(ctx)
	if err != nil {
		return nil, err
	}
	key := actor.Key{Namespace: req.Namespace, ID: req.ActorId}
	if err := r.deliverAlarm(telemetry.Incoming(ctx), key, epoch, req.Hint); err != nil {
		return nil, status.Error(codes.Aborted, "alarm not confirmed")
	}
	telemetry.Alarms.WithLabelValues("peer").Inc()
	return &actor.Response{}, nil
}
