package cluster

import (
	"context"
	"errors"
	"hash/fnv"
	"io"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	hopsHeader                    = "x-forwarded-hops"
	defaultStreamHandshakeTimeout = 5 * time.Second
)

func (r *Router) ForwardStream(w pb.InternalActorService_ForwardStreamServer) error {
	ctx := telemetry.Incoming(w.Context())
	epoch, err := r.admit(ctx)
	if err != nil {
		return err
	}
	hops := metadata.ValueFromIncomingContext(ctx, hopsHeader)
	if len(hops) != 1 || hops[0] != "1" && hops[0] != "2" {
		return status.Error(codes.FailedPrecondition, "InvalidHops")
	}
	err = r.manager.ServeStream(ctx, w, func(ctx context.Context, f *actor.Frame, local func(uint64) (actor.Endpoint, error)) (actor.Endpoint, error) {
		if r.draining.Load() || !r.pub.Ready() || !r.hasNamespace(f.Namespace) {
			return nil, actor.ErrMoved
		}
		key := actor.Key{Namespace: f.Namespace, ID: f.ActorId}
		if r.isRendezvousEphemeral(f.Namespace) {
			if _, moved := r.handedOffPeer(key); moved {
				return nil, actor.ErrMoved
			}
			return local(0)
		}
		pinned, err := r.localEpoch(ctx, key, epoch)
		if err != nil {
			return nil, err
		}
		return local(pinned)
	})
	if errors.Is(err, actor.ErrMoved) {
		return status.Error(codes.FailedPrecondition, "ActorMoved")
	}
	return actor.StreamStatus(err)
}

// Stream retries only the read-only subscription handshake. After the first
// owner acknowledgement, reconnect and the application cursor belong to the
// client; never replay a buffered client mutation on a different owner.
func (r *Router) Stream(ctx context.Context, first *actor.Frame, local func(uint64) (actor.Endpoint, error)) (actor.Endpoint, error) {
	key := actor.Key{Namespace: first.Namespace, ID: first.ActorId}
	failed := make(map[store.ID]bool)
	for attempt, spillovers := 0, 0; attempt < 5; {
		if !r.pub.Ready() || r.draining.Load() {
			return nil, actor.ErrUnavailable
		}
		target, err := r.resolve(ctx, key, attempt > 0, failed)
		var endpoint actor.Endpoint
		if err == nil {
			switch {
			case target.peer.Node == r.pub.Self().Node && r.rejectsLocalCold(key, target.epoch):
				err = errColdPlacementRejected
			case target.peer.Node == r.pub.Self().Node:
				if r.isRendezvousEphemeral(key.Namespace) {
					endpoint, err = local(0)
				} else {
					var epoch uint64
					epoch, err = r.localEpoch(ctx, key, target.epoch)
					if err == nil {
						endpoint, err = local(epoch)
					}
				}
			default:
				endpoint, err = r.proxy(ctx, first, target)
			}
		}
		if err == nil {
			return endpoint, nil
		}
		if errors.Is(err, errColdPlacementRejected) {
			if !r.spilloverAllowed(ctx, spillovers) {
				return nil, actor.ErrUnavailable
			}
			spillovers++
			continue
		}
		if errors.Is(err, store.ErrThrottled) {
			return nil, actor.ErrOverloaded
		}
		if !errors.Is(err, actor.ErrMoved) && !errors.Is(err, actor.ErrUnavailable) {
			return nil, err
		}
		r.mu.Lock()
		delete(r.routes, key)
		r.mu.Unlock()
		if target.epoch == 0 && target.peer.Node != (store.ID{}) {
			failed[target.peer.Node] = true
		}
		if attempt == 4 {
			break
		}
		delay := 250 * time.Millisecond << attempt
		select {
		case <-ctx.Done():
			return nil, actor.ErrUnavailable
		case <-time.After(delay + r.Jitter(delay)):
		}
		attempt++
	}
	return nil, actor.ErrUnavailable
}

type proxyStream struct {
	pb.InternalActorService_ForwardStreamClient
	ready   *actor.Frame
	cancel  context.CancelFunc
	release func()
	done    <-chan struct{}
}

func (s *proxyStream) Close() {
	s.cancel()
	s.release()
}

// Recv carries peer status; the router can independently stop this leg.
func (s *proxyStream) Done() <-chan struct{} { return s.done }

func (s *proxyStream) Recv() (*actor.Frame, error) {
	if s.ready != nil {
		f := s.ready
		s.ready = nil
		return f, nil
	}
	f, err := s.InternalActorService_ForwardStreamClient.Recv()
	return f, streamError(err)
}

func streamError(err error) error {
	switch status.Code(err) {
	case codes.OK:
		return nil
	case codes.ResourceExhausted:
		return actor.ErrOverloaded
	case codes.InvalidArgument:
		return actor.ErrInvalid
	case codes.NotFound:
		return actor.ErrNotFound
	case codes.AlreadyExists:
		return actor.ErrConflict
	default:
		return actor.ErrUnavailable
	}
}

func (r *Router) proxy(ctx context.Context, first *actor.Frame, target route) (actor.Endpoint, error) {
	hash := fnv.New32a()
	hash.Write([]byte(first.Namespace + "\x00" + first.ActorId))
	client, release, err := r.borrowPeer(target.peer, int(hash.Sum32()%streamShards))
	if err != nil {
		return nil, err
	}
	timeout := r.streamHandshakeTimeout
	if timeout <= 0 {
		timeout = defaultStreamHandshakeTimeout
	}
	ctx, cancel := context.WithCancel(outgoing(ctx, target))
	ctx = metadata.AppendToOutgoingContext(ctx, hopsHeader, "1")
	timer := time.AfterFunc(timeout, cancel)
	stream, err := client.ForwardStream(ctx)
	if err == nil {
		if err = stream.Send(first); err == nil || errors.Is(err, io.EOF) {
			var ready *actor.Frame
			ready, err = stream.Recv()
			if err == nil {
				if timer.Stop() {
					return &proxyStream{stream, ready, cancel, release, r.done}, nil
				}
				err = context.DeadlineExceeded
			}
			if status.Code(err) == codes.FailedPrecondition {
				reason, trailers := status.Convert(err).Message(), stream.Trailer()
				r.rejected(target.peer.Node, reason, trailers)
				if target.epoch == 0 && coldPlacementRejected(reason, trailers) {
					err = errColdPlacementRejected
				}
			}
		}
	}
	timer.Stop()
	cancel()
	release()
	if errors.Is(err, errColdPlacementRejected) {
		return nil, err
	}
	return nil, streamError(err)
}
