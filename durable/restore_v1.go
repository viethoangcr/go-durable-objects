package durable

import (
	"context"
	"errors"
	"io"

	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

func (s *session) restore(ctx context.Context, path string) error {
	ctx = telemetry.WithPurpose(ctx, "restore")
	select {
	case s.p.restores <- struct{}{}:
		defer func() { <-s.p.restores }()
	case <-ctx.Done():
		return ctx.Err()
	}
	m := s.m
	if m.Format == manifestFormatV2 {
		return s.restoreV2(ctx, path, m)
	}
	chain := make([]reference, m.Latest.Batch-m.Snapshot.Batch+1)
	for r := m.Latest; ; {
		if r.Batch == m.Snapshot.Batch {
			if !m.Snapshot.covers(r) {
				return errors.New("snapshot reference mismatch")
			}
			chain[0] = m.Snapshot
			break
		}
		chain[r.Batch-m.Snapshot.Batch] = r
		prev, err := s.p.parent(ctx, s.key, m.Generation, r)
		if err != nil {
			return err
		}
		r = prev
	}
	s.objectCount = len(chain)
	return s.tracker.Restore(ctx, path, m.Latest.Head.Pos, func() (io.ReadCloser, error) {
		if len(chain) == 0 {
			return nil, io.EOF
		}
		r := chain[0]
		chain = chain[1:]
		return s.reader(ctx, r)
	})
}
