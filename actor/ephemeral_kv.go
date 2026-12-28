package actor

import (
	"bytes"
	"context"
	"encoding/json"
	"time"
)

// EphemeralKVOptions limits the memory of one EphemeralKV. Zero values use the
// defaults.
type EphemeralKVOptions struct {
	MaxKeys       int // default 1024
	MaxValueBytes int // default 64 KiB
	MaxTotalBytes int // keys and values, default 4 MiB
	// IdleTTL is Definition.IdleTTL for EphemeralKVDefinition. An evicted actor
	// loses its keys, so keep it longer than the longest key TTL.
	IdleTTL time.Duration
}

type kvEntry struct {
	value     []byte
	expiresAt time.Time
}

// EphemeralKV is a bounded in-memory map with a TTL on every key, for state
// such as one-time tokens and nonces. Use it as the State of an Ephemeral
// actor; it is not safe for concurrent use. Every key is lost with the actor.
//
// The map overwrites its own copy of a value when the key goes away. An expired
// key goes away when it is next used or when room is needed. Copies held by
// callers and transports are not covered.
type EphemeralKV struct {
	opts  EphemeralKVOptions
	items map[string]kvEntry
	bytes int
}

// NewEphemeralKV returns an empty EphemeralKV.
func NewEphemeralKV(opts EphemeralKVOptions) *EphemeralKV {
	if opts.MaxKeys <= 0 {
		opts.MaxKeys = 1024
	}
	if opts.MaxValueBytes <= 0 {
		opts.MaxValueBytes = 64 << 10
	}
	if opts.MaxTotalBytes <= 0 {
		opts.MaxTotalBytes = 4 << 20
	}
	return &EphemeralKV{opts: opts, items: make(map[string]kvEntry)}
}

// lookup returns an unexpired entry and removes an expired one.
func (kv *EphemeralKV) lookup(key string) (kvEntry, bool) {
	e, ok := kv.items[key]
	if ok && !time.Now().Before(e.expiresAt) {
		kv.remove(key)
		return kvEntry{}, false
	}
	return e, ok
}

func (kv *EphemeralKV) remove(key string) {
	e := kv.items[key]
	clear(e.value)
	kv.bytes -= len(key) + len(e.value)
	delete(kv.items, key)
}

// Get returns a copy of the value of key.
func (kv *EphemeralKV) Get(key string) ([]byte, bool) {
	e, ok := kv.lookup(key)
	return bytes.Clone(e.value), ok
}

// Set creates or replaces key. It returns ErrOverloaded, leaving any old value
// in place, when the map has no room.
func (kv *EphemeralKV) Set(key string, value []byte, ttl time.Duration) error {
	if key == "" || ttl <= 0 || len(value) > kv.opts.MaxValueBytes {
		return ErrInvalid
	}
	old, exists := kv.lookup(key)
	keys, size := 1, len(key)+len(value)
	if exists {
		keys, size = 0, len(value)-len(old.value)
	}
	full := func() bool {
		return len(kv.items)+keys > kv.opts.MaxKeys || kv.bytes+size > kv.opts.MaxTotalBytes
	}
	if full() {
		for k := range kv.items {
			kv.lookup(k)
		}
		// The sweep can also expire key itself.
		if _, still := kv.items[key]; exists && !still {
			keys, size = 1, len(key)+len(value)
		}
		if full() {
			return ErrOverloaded
		}
	}
	value = bytes.Clone(value) // before remove, which clears the old value
	if _, ok := kv.items[key]; ok {
		kv.remove(key)
	}
	kv.items[key] = kvEntry{value, time.Now().Add(ttl)}
	kv.bytes += len(key) + len(value)
	return nil
}

// SetIfAbsent creates key and reports whether it did.
func (kv *EphemeralKV) SetIfAbsent(key string, value []byte, ttl time.Duration) (bool, error) {
	if ttl <= 0 || len(value) > kv.opts.MaxValueBytes {
		return false, ErrInvalid
	}
	if _, ok := kv.lookup(key); ok {
		return false, nil
	}
	err := kv.Set(key, value, ttl)
	return err == nil, err
}

// GetAndDelete returns the value of key and removes it.
func (kv *EphemeralKV) GetAndDelete(key string) ([]byte, bool) {
	value, ok := kv.Get(key)
	if ok {
		kv.remove(key)
	}
	return value, ok
}

// Delete removes key and reports whether it was present.
func (kv *EphemeralKV) Delete(key string) bool {
	_, ok := kv.lookup(key)
	if ok {
		kv.remove(key)
	}
	return ok
}

// Clear removes every key.
func (kv *EphemeralKV) Clear() {
	for k := range kv.items {
		kv.remove(k)
	}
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

// EphemeralKVDefinition returns an Ephemeral namespace where each actor is one
// EphemeralKV. Its methods get, set, set_if_absent, get_and_delete and delete
// take JSON: "key", base64 "value" and "ttl_ms" (at most one year). They reply with JSON: "found"
// and "value", "created" or "deleted", leaving out false and empty fields.
//
// Retries run again, as for any Ephemeral actor. After a lost reply, a repeated
// set_if_absent reports the key as taken and a repeated get_and_delete finds
// nothing.
func EphemeralKVDefinition(opts EphemeralKVOptions) Definition {
	handle := func(op func(*EphemeralKV, ephemeralKVRequest) (ephemeralKVResponse, error)) func(context.Context, *Turn, *Request) (*Response, error) {
		return func(_ context.Context, t *Turn, req *Request) (*Response, error) {
			var in ephemeralKVRequest
			if json.Unmarshal(req.Payload, &in) != nil || in.Key == "" {
				return nil, ErrInvalid
			}
			out, err := op(t.State().(*EphemeralKV), in)
			if err != nil {
				return nil, err
			}
			payload, err := json.Marshal(out)
			return &Response{Payload: payload}, err
		}
	}
	ttl := func(in ephemeralKVRequest) time.Duration {
		if in.TTLMS > int64(maxKVTTL/time.Millisecond) {
			return 0 // Set rejects it
		}
		return time.Duration(in.TTLMS) * time.Millisecond
	}
	return Definition{
		Ephemeral:    true,
		IdleTTL:      opts.IdleTTL,
		NewState:     func(Key) any { return NewEphemeralKV(opts) },
		OnDeactivate: func(_ context.Context, _ Key, state any) { state.(*EphemeralKV).Clear() },
		Methods: map[string]Method{
			"get": {ReadOnly: true, Retryable: true, Handle: handle(func(kv *EphemeralKV, in ephemeralKVRequest) (out ephemeralKVResponse, err error) {
				out.Value, out.Found = kv.Get(in.Key)
				return out, nil
			})},
			"set": {Retryable: true, Handle: handle(func(kv *EphemeralKV, in ephemeralKVRequest) (out ephemeralKVResponse, err error) {
				return out, kv.Set(in.Key, in.Value, ttl(in))
			})},
			"set_if_absent": {Handle: handle(func(kv *EphemeralKV, in ephemeralKVRequest) (out ephemeralKVResponse, err error) {
				out.Created, err = kv.SetIfAbsent(in.Key, in.Value, ttl(in))
				return out, err
			})},
			"get_and_delete": {Handle: handle(func(kv *EphemeralKV, in ephemeralKVRequest) (out ephemeralKVResponse, err error) {
				out.Value, out.Found = kv.GetAndDelete(in.Key)
				return out, nil
			})},
			"delete": {Retryable: true, Handle: handle(func(kv *EphemeralKV, in ephemeralKVRequest) (out ephemeralKVResponse, err error) {
				out.Deleted = kv.Delete(in.Key)
				return out, nil
			})},
		},
	}
}

// maxKVTTL keeps a ttl_ms from overflowing time.Duration.
const maxKVTTL = 365 * 24 * time.Hour
