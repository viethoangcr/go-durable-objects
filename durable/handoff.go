package durable

import (
	"context"
	"errors"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

const handoffOrphanTTL = 15 * time.Minute

// PutEphemeralHandoff uploads a temporary single-use ephemeral state snapshot
// during graceful drain so a successor peer can restore it via Handoff.
func (p *Publisher) PutEphemeralHandoff(ctx context.Context, key actor.Key, data []byte) (string, error) {
	if len(data) == 0 || len(data) > store.MaxSnapshotBytes {
		return "", actor.ErrInvalid
	}
	k, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return "", actor.ErrInvalid
	}
	handoffKey := k.Handoff(store.NewID())
	_, applied, err := p.data.PutIfAbsent(telemetry.WithPurpose(ctx, "handoff"), handoffKey, data)
	if err != nil {
		return "", err
	}
	if !applied {
		return "", actor.ErrUnavailable
	}
	return handoffKey, nil
}

// TakeEphemeralHandoff validates handoffKey against key, downloads the
// temporary ephemeral snapshot, and best-effort deletes the blob.
func (p *Publisher) TakeEphemeralHandoff(ctx context.Context, key actor.Key, handoffKey string) ([]byte, error) {
	expected, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return nil, actor.ErrInvalid
	}
	parsed, _, ok := store.ParseHandoffKey(handoffKey)
	if !ok || parsed != expected {
		return nil, actor.ErrInvalid
	}
	body, _, err := p.data.Get(telemetry.WithPurpose(ctx, "handoff"), handoffKey)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, actor.ErrNotFound
		}
		return nil, err
	}
	p.DeleteEphemeralHandoff(ctx, handoffKey)
	return body, nil
}

// DeleteEphemeralHandoff removes a temporary ephemeral handoff blob on a best-effort basis.
func (p *Publisher) DeleteEphemeralHandoff(ctx context.Context, handoffKey string) {
	if _, _, ok := store.ParseHandoffKey(handoffKey); !ok {
		return
	}
	if st, ok := p.data.(collector); ok {
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = st.DeleteImmutable(telemetry.WithPurpose(delCtx, "handoff"), handoffKey)
	}
}
