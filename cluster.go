package godo

import (
	"context"
	"time"

	"github.com/viethoangcr/go-durable-objects/durable"
)

// Peer returns this boot's published peer metadata in durable mode, or the zero
// value before Start or in volatile mode.
func (a *App) Peer() durable.Peer {
	a.mu.Lock()
	dp := a.durablePub
	a.mu.Unlock()
	if dp == nil {
		return durable.Peer{}
	}
	return dp.Self()
}

// PeerAddr returns the bound peer mTLS listener address, or empty if clustering
// is disabled or Start has not completed.
func (a *App) PeerAddr() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.peerAddr
}

func maxSchema(schemas map[string]durable.NamespaceSchema) uint32 {
	var maxV uint32
	for _, s := range schemas {
		if s.MaxSchema > maxV {
			maxV = s.MaxSchema
		}
	}
	return maxV
}

// watchLease monitors the monotonic lease deadline, Done channel, and process
// scheduling pauses without blocking on storage or RPC I/O. It never calls
// os.Exit; callers needing immediate process termination configure
// ServerOptions.OnLeaseLoss.
func (a *App) watchLease(ctx context.Context, done <-chan struct{}, deadline func() time.Time, ttl time.Duration) {
	last := time.Now()
	for {
		until := deadline()
		alarm := time.After(time.Until(until))
		now := time.Now()
		if now.Sub(last) >= 3*ttl {
			break
		}
		if !now.Before(until) {
			if now.Before(deadline()) {
				continue
			}
			break
		}
		last = now
		select {
		case <-ctx.Done():
			return
		case <-done:
		case <-alarm:
			continue
		}
		break
	}
	if ctx.Err() == nil {
		a.leaseLost()
	}
}

// leaseLost records the fatal error and calls OnLeaseLoss on its own goroutine.
func (a *App) leaseLost() {
	a.fail(durable.ErrFenced)
	if fn := a.cfg.Server.OnLeaseLoss; fn != nil {
		go fn()
	}
}
