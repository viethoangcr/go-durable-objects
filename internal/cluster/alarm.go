package cluster

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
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
	return preferredAlarmSystem(key, r.peers).Node == r.pub.Self().Node
}

// preferredAlarmSystem chooses a shard scanner among advertised peers whose
// namespace set is a superset of every other advertised peer's set. This keeps
// alarm scanning on a replica that knows every namespace in a rolling upgrade
// where older replicas advertise a smaller set, while legacy-only clusters keep
// the original all-peer rendezvous. If no advertised peer has a superset set,
// it falls back to the namespace-agnostic rendezvous rather than electing none.
func preferredAlarmSystem(key actor.Key, peers map[store.ID]durable.Peer) durable.Peer {
	hasAdvertised := false
	for _, p := range peers {
		if !p.Draining && p.Address != "" && len(p.Namespaces) > 0 {
			hasAdvertised = true
			break
		}
	}
	if !hasAdvertised {
		return preferredSystem(key, peers)
	}
	eligible := make(map[store.ID]bool)
	for id, p := range peers {
		if p.Draining || p.Address == "" || len(p.Namespaces) == 0 {
			continue
		}
		superset := true
		for _, q := range peers {
			if q.Draining || q.Address == "" || len(q.Namespaces) == 0 {
				continue
			}
			if len(q.Namespaces) > len(p.Namespaces) {
				superset = false
				break
			}
			for ns := range q.Namespaces {
				if _, ok := p.Namespaces[ns]; !ok {
					superset = false
					break
				}
			}
			if !superset {
				break
			}
		}
		if superset {
			eligible[id] = true
		}
	}
	if len(eligible) == 0 {
		return preferredSystem(key, peers)
	}
	var best durable.Peer
	var score [32]byte
	for id := range eligible {
		p := peers[id]
		h := sha256.Sum256([]byte(key.Namespace + "\x00" + key.ID + "\x00" + id.String()))
		if best.Address == "" || bytes.Compare(h[:], score[:]) > 0 {
			best, score = p, h
		}
	}
	return best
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
