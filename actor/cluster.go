package actor

import (
	"context"

	"github.com/viethoangcr/go-durable-objects/internal/seal"
)

// clusterOps are the operations that routing between nodes needs.
type clusterOps struct{ m *Manager }

// Cluster is for this module's own router. It has no compatibility promise, and
// other modules cannot call it directly.
func (m *Manager) Cluster(seal.Token) clusterOps { return clusterOps{m} }

// HasEpoch reports whether an active incarnation of key holds epoch.
func (o clusterOps) HasEpoch(key Key, epoch uint64) bool { return o.m.hasEpoch(key, epoch) }

// LocalEpoch returns the epoch of the active incarnation of key, if any.
func (o clusterOps) LocalEpoch(key Key) (uint64, bool) { return o.m.localEpoch(key) }

// InvokeAt pins a known route to an already acquired incarnation. Zero
// permits ordinary cold activation, including the publisher's ownership CAS.
func (o clusterOps) InvokeAt(ctx context.Context, req *Request, epoch uint64) (*Response, error) {
	return o.m.invokeAt(ctx, req, epoch, nil)
}

// WarmIf is Warm with an admission check that runs once there is capacity to
// restore the actor. The check runs outside manager locks and must honor ctx.
func (o clusterOps) WarmIf(ctx context.Context, key Key, check func() error) error {
	return o.m.warmIf(ctx, key, check)
}

// Saturated reports whether new cold actors should go to healthier peers.
func (o clusterOps) Saturated() bool { return o.m.saturated() }

// TriggerAlarm delivers the alarm that hint describes. Admission pins the epoch,
// and the final turn checks the schedule again after external I/O.
func (o clusterOps) TriggerAlarm(ctx context.Context, key Key, epoch uint64, hint string) error {
	return o.m.triggerAlarm(ctx, key, epoch, hint)
}

// StreamStatus maps a stream error to its public gRPC status.
func (clusterOps) StreamStatus(err error) error { return streamStatus(err) }
