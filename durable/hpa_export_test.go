package durable

import (
	"context"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// IsolateTestZstd replaces the package-level lazy zstd encoder/decoder for the
// duration of one synctest bubble so pooled channels are never shared across
// bubbles. Call inside synctest.Test and defer the returned cleanup function.
func IsolateTestZstd() func() {
	oldEnc, oldDec := zstdEnc, zstdDec
	enc, _ := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	dec, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(store.MaxBatchBytes))
	zstdEnc, zstdDec = enc, dec
	return func() {
		if enc != nil {
			_ = enc.Close()
		}
		if dec != nil {
			dec.Close()
		}
		zstdEnc, zstdDec = oldEnc, oldDec
	}
}

// StartTestPeer creates a distributed Publisher backed by custom data and
// control stores for multi-pod cluster simulations in durable_test.
func StartTestPeer(ctx context.Context, data, control store.Store, prefix string, ttl time.Duration, peer Peer) (*Publisher, error) {
	// No background idle receipts: emitIdleAck takes s.mu while latencyStore
	// sleeps on virtual timers, which freezes synctest (see
	// TestTakeoverPreservesExistingAck).
	cfg := testConfig(ttl, peer)
	// The server's concurrency limits, independently of library defaults.
	cfg.Limits = ConcurrencyConfig{MaxUploads: 64, MaxRestores: 32}
	return startPeer(ctx, data, control, prefix, cfg, nil)
}
