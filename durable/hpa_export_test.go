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
func StartTestPeer(ctx context.Context, data, control store.Store, prefix string, ttl time.Duration, peer Peer, enableJournal bool) (*Publisher, error) {
	p, err := startPeer(ctx, data, control, prefix, ttl, peer, nil)
	if err != nil {
		return nil, err
	}
	// Simulate the server's concurrency limits independently of library defaults.
	p.uploads = make(chan struct{}, 64)
	p.restores = make(chan struct{}, 32)
	p.legacyWrites = !enableJournal
	p.enableJournal = enableJournal
	p.enableInline = enableJournal
	if enableJournal {
		// Disable background idle-ack timers in synctest simulations: emitIdleAck
		// fires via time.AfterFunc and acquires s.mu while latencyStore sleeps on
		// virtual timers, which freezes synctest virtual time (see TestTakeoverPreservesExistingAck).
		p.idleConfirmDelay = 0
		p.minCompactBytes = 1 << 20
		p.minCompactObjects = 32
		p.shareCompactionCAS = true
	}
	return p, nil
}
