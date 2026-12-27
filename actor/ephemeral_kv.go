package actor

import (
	"bytes"
	"context"
	"encoding/json"
	"time"
)

const (
	defaultEphemeralKVMaxKeys       = 1024
	defaultEphemeralKVMaxValueBytes = 64 << 10
	defaultEphemeralKVMaxTotalBytes = 4 << 20
)

// EphemeralKVOptions bounds per-actor RAM usage and configures TTL expiration
// and routing mode for EphemeralKV and EphemeralKVDefinition.
type EphemeralKVOptions struct {
	MaxKeys           int
	MaxValueBytes     int
	MaxTotalBytes     int
	IdleTTL           time.Duration
	RendezvousRouting bool
	// Now overrides the clock for deterministic unit tests; nil uses time.Now.
	Now func() time.Time
}

func (o *EphemeralKVOptions) defaults() {
	if o.MaxKeys <= 0 {
		o.MaxKeys = defaultEphemeralKVMaxKeys
	}
	if o.MaxValueBytes <= 0 {
		o.MaxValueBytes = defaultEphemeralKVMaxValueBytes
	}
	if o.MaxTotalBytes <= 0 {
		o.MaxTotalBytes = defaultEphemeralKVMaxTotalBytes
	}
	if o.Now == nil {
		o.Now = time.Now
	}
}

type kvEntry struct {
	value     []byte
	expiresAt time.Time
}

// EphemeralKV is a bounded, strictly RAM-only key-value store with TTL
// expiration, atomic set-if-absent, and atomic get-and-delete (use-once tokens
// or nonces). It is intended for use inside single-writer ephemeral actor
// turns; values are zeroed on delete, expiry, and Clear and are never written
// to SQLite, disk, object storage, logs, or metric labels.
//
// All keys are lost without recovery on pod crash, restart, eviction, or
// cluster rebalance. Callers requiring durability must use a durable actor.
type EphemeralKV struct {
	opts  EphemeralKVOptions
	items map[string]kvEntry
	bytes int
}

// NewEphemeralKV creates an empty EphemeralKV with validated bounds.
func NewEphemeralKV(opts EphemeralKVOptions) *EphemeralKV {
	opts.defaults()
	return &EphemeralKV{
		opts:  opts,
		items: make(map[string]kvEntry),
	}
}

func (kv *EphemeralKV) now() time.Time {
	return kv.opts.Now()
}

func (kv *EphemeralKV) remove(key string, e kvEntry) {
	clear(e.value)
	kv.bytes -= len(key) + len(e.value)
	delete(kv.items, key)
}

func (kv *EphemeralKV) sweepExpired(now time.Time) {
	for k, e := range kv.items {
		if !now.Before(e.expiresAt) {
			kv.remove(k, e)
		}
	}
}

// Get returns a copy of key's value if present and unexpired.
func (kv *EphemeralKV) Get(key string) ([]byte, bool) {
	if key == "" {
		return nil, false
	}
	e, ok := kv.items[key]
	if !ok {
		return nil, false
	}
	if !kv.now().Before(e.expiresAt) {
		kv.remove(key, e)
		return nil, false
	}
	return bytes.Clone(e.value), true
}

// Set stores or overwrites key with a positive ttl.
func (kv *EphemeralKV) Set(key string, value []byte, ttl time.Duration) error {
	return kv.put(key, value, ttl, false)
}

// SetIfAbsent atomically creates key with ttl only if it does not exist or has
// already expired. It returns true when the key was created.
func (kv *EphemeralKV) SetIfAbsent(key string, value []byte, ttl time.Duration) (bool, error) {
	if key == "" || ttl <= 0 || len(value) > kv.opts.MaxValueBytes {
		return false, ErrInvalid
	}
	now := kv.now()
	if e, ok := kv.items[key]; ok {
		if now.Before(e.expiresAt) {
			return false, nil
		}
		kv.remove(key, e)
	}
	if err := kv.putAt(key, value, now.Add(ttl), now); err != nil {
		return false, err
	}
	return true, nil
}

func (kv *EphemeralKV) put(key string, value []byte, ttl time.Duration, _ bool) error {
	if key == "" || ttl <= 0 || len(value) > kv.opts.MaxValueBytes {
		return ErrInvalid
	}
	now := kv.now()
	return kv.putAt(key, value, now.Add(ttl), now)
}

func (kv *EphemeralKV) putAt(key string, value []byte, expiresAt, now time.Time) error {
	old, exists := kv.items[key]
	delta := len(key) + len(value)
	newKeys := len(kv.items) + 1
	if exists {
		delta = len(value) - len(old.value)
		newKeys = len(kv.items)
	}
	if newKeys > kv.opts.MaxKeys || kv.bytes+delta > kv.opts.MaxTotalBytes {
		kv.sweepExpired(now)
		old, exists = kv.items[key]
		delta = len(key) + len(value)
		newKeys = len(kv.items) + 1
		if exists {
			delta = len(value) - len(old.value)
			newKeys = len(kv.items)
		}
		if newKeys > kv.opts.MaxKeys || kv.bytes+delta > kv.opts.MaxTotalBytes {
			return ErrOverloaded
		}
	}
	if exists {
		clear(old.value)
	}
	stored := bytes.Clone(value)
	kv.items[key] = kvEntry{value: stored, expiresAt: expiresAt}
	kv.bytes += delta
	return nil
}

// GetAndDelete atomically returns key's value and removes it (use-once token
// or nonce semantics), zeroing the internal buffer immediately.
func (kv *EphemeralKV) GetAndDelete(key string) ([]byte, bool) {
	if key == "" {
		return nil, false
	}
	e, ok := kv.items[key]
	if !ok {
		return nil, false
	}
	now := kv.now()
	if !now.Before(e.expiresAt) {
		kv.remove(key, e)
		return nil, false
	}
	out := bytes.Clone(e.value)
	kv.remove(key, e)
	return out, true
}

// Delete removes key if present and zeroes its stored bytes.
func (kv *EphemeralKV) Delete(key string) bool {
	if key == "" {
		return false
	}
	e, ok := kv.items[key]
	if !ok {
		return false
	}
	alive := kv.now().Before(e.expiresAt)
	kv.remove(key, e)
	return alive
}

// Len returns the number of currently unexpired keys.
func (kv *EphemeralKV) Len() int {
	kv.sweepExpired(kv.now())
	return len(kv.items)
}

// Clear zeroes all stored values and drops every entry.
func (kv *EphemeralKV) Clear() {
	for k, e := range kv.items {
		clear(e.value)
		delete(kv.items, k)
	}
	kv.bytes = 0
}

type ephemeralKVRequest struct {
	Key   string `json:"key"`
	Value []byte `json:"value,omitempty"`
	TTLMS int64  `json:"ttl_ms,omitempty"`
}

type ephemeralKVResponse struct {
	Found   bool   `json:"found,omitempty"`
	Created bool   `json:"created,omitempty"`
	Deleted bool   `json:"deleted,omitempty"`
	Value   []byte `json:"value,omitempty"`
}

// EphemeralKVDefinition returns a ready-to-register pure-RAM ephemeral actor
// Definition exposing JSON methods "get", "set", "set_if_absent",
// "get_and_delete", and "delete".
//
// Strict safety & privacy contract: this definition sets Ephemeral: true with
// nil Migrations and nil Snapshot/Restore so values and secrets are never
// written to SQLite, local temp files, object storage, WAL/LTX, PITR history,
// logs, or Prometheus labels. All keys are zeroed on delete, expiry, and
// OnDeactivate and are lost without recovery on crash, restart, eviction, or
// rebalance.
func EphemeralKVDefinition(opts EphemeralKVOptions) Definition {
	opts.defaults()
	parse := func(req *Request) (ephemeralKVRequest, error) {
		var r ephemeralKVRequest
		if err := json.Unmarshal(req.Payload, &r); err != nil || r.Key == "" {
			return ephemeralKVRequest{}, ErrInvalid
		}
		return r, nil
	}
	encode := func(resp ephemeralKVResponse) (*Response, error) {
		b, err := json.Marshal(resp)
		if err != nil {
			return nil, ErrUnavailable
		}
		return &Response{Payload: b}, nil
	}
	return Definition{
		Ephemeral:         true,
		RendezvousRouting: opts.RendezvousRouting,
		IdleTTL:           opts.IdleTTL,
		NewState:          func(Key) any { return NewEphemeralKV(opts) },
		OnDeactivate: func(_ context.Context, lc LifecycleContext) {
			if kv, ok := lc.State.(*EphemeralKV); ok {
				kv.Clear()
			}
		},
		Methods: map[string]Method{
			"get": {
				ReadOnly:  true,
				Retryable: true,
				Handle: func(_ context.Context, t *Turn, req *Request) (*Response, error) {
					in, err := parse(req)
					if err != nil {
						return nil, err
					}
					kv, _ := StateAs[*EphemeralKV](t)
					val, ok := kv.Get(in.Key)
					return encode(ephemeralKVResponse{Found: ok, Value: val})
				},
			},
			"set": {
				Retryable: true,
				Handle: func(_ context.Context, t *Turn, req *Request) (*Response, error) {
					in, err := parse(req)
					if err != nil || in.TTLMS <= 0 {
						return nil, ErrInvalid
					}
					kv, _ := StateAs[*EphemeralKV](t)
					if err := kv.Set(in.Key, in.Value, time.Duration(in.TTLMS)*time.Millisecond); err != nil {
						return nil, err
					}
					return encode(ephemeralKVResponse{})
				},
			},
			"set_if_absent": {
				Handle: func(_ context.Context, t *Turn, req *Request) (*Response, error) {
					in, err := parse(req)
					if err != nil || in.TTLMS <= 0 {
						return nil, ErrInvalid
					}
					kv, _ := StateAs[*EphemeralKV](t)
					created, err := kv.SetIfAbsent(in.Key, in.Value, time.Duration(in.TTLMS)*time.Millisecond)
					if err != nil {
						return nil, err
					}
					return encode(ephemeralKVResponse{Created: created})
				},
			},
			"get_and_delete": {
				Handle: func(_ context.Context, t *Turn, req *Request) (*Response, error) {
					in, err := parse(req)
					if err != nil {
						return nil, err
					}
					kv, _ := StateAs[*EphemeralKV](t)
					val, ok := kv.GetAndDelete(in.Key)
					return encode(ephemeralKVResponse{Found: ok, Value: val})
				},
			},
			"delete": {
				Retryable: true,
				Handle: func(_ context.Context, t *Turn, req *Request) (*Response, error) {
					in, err := parse(req)
					if err != nil {
						return nil, err
					}
					kv, _ := StateAs[*EphemeralKV](t)
					deleted := kv.Delete(in.Key)
					return encode(ephemeralKVResponse{Deleted: deleted})
				},
			},
		},
	}
}
