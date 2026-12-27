package actor

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func TestEphemeralKVPrimitivesAndZeroing(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	kv := NewEphemeralKV(EphemeralKVOptions{
		MaxKeys:       2,
		MaxValueBytes: 16,
		MaxTotalBytes: 32,
		Now:           func() time.Time { return now },
	})

	// Validation
	if err := kv.Set("", []byte("v"), time.Second); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty key = %v, want ErrInvalid", err)
	}
	if err := kv.Set("k", []byte("v"), 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("zero ttl = %v, want ErrInvalid", err)
	}
	if err := kv.Set("k", make([]byte, 17), time.Second); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized value = %v, want ErrInvalid", err)
	}

	// SetIfAbsent + Get + expiry
	created, err := kv.SetIfAbsent("tok", []byte("secret-1"), 5*time.Second)
	if err != nil || !created {
		t.Fatalf("SetIfAbsent first = %v, %v", created, err)
	}
	created, err = kv.SetIfAbsent("tok", []byte("secret-2"), 5*time.Second)
	if err != nil || created {
		t.Fatalf("SetIfAbsent duplicate = %v, %v", created, err)
	}
	got, ok := kv.Get("tok")
	if !ok || string(got) != "secret-1" {
		t.Fatalf("Get = %q, %v", got, ok)
	}
	// Mutating caller slice must not corrupt stored bytes.
	got[0] = 'X'
	got2, _ := kv.Get("tok")
	if string(got2) != "secret-1" {
		t.Fatalf("caller mutation leaked: %q", got2)
	}

	// GetAndDelete (use-once token) zeroes internal buffer and removes key.
	internalRef := kv.items["tok"].value
	once, ok := kv.GetAndDelete("tok")
	if !ok || string(once) != "secret-1" {
		t.Fatalf("GetAndDelete = %q, %v", once, ok)
	}
	if !bytes.Equal(internalRef, make([]byte, len(internalRef))) {
		t.Fatalf("expected internal buffer zeroed after GetAndDelete, got %x", internalRef)
	}
	if _, ok := kv.GetAndDelete("tok"); ok {
		t.Fatal("second GetAndDelete must fail")
	}

	// MaxKeys and expiry sweep
	if err := kv.Set("a", []byte("1"), 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := kv.Set("b", []byte("2"), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := kv.Set("c", []byte("3"), 10*time.Second); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("exceeding MaxKeys = %v, want ErrOverloaded", err)
	}
	now = now.Add(3 * time.Second)
	// Expired "a" is swept automatically when capacity is needed.
	if err := kv.Set("c", []byte("3"), 10*time.Second); err != nil {
		t.Fatalf("Set after expiry sweep: %v", err)
	}
	if kv.Len() != 2 {
		t.Fatalf("Len = %d, want 2", kv.Len())
	}

	// Clear zeroes all remaining entries.
	refB := kv.items["b"].value
	kv.Clear()
	if !bytes.Equal(refB, make([]byte, len(refB))) {
		t.Fatalf("expected buffer zeroed on Clear, got %x", refB)
	}
	if kv.Len() != 0 {
		t.Fatalf("Len after Clear = %d, want 0", kv.Len())
	}
}

func TestEphemeralKVDefinitionZeroDiskZeroStore(t *testing.T) {
	var acquires atomic.Int32
	pub := countingPub{onAcquire: func() { acquires.Add(1) }}
	dir := t.TempDir()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	var clock atomic.Pointer[time.Time]
	clock.Store(&now)

	reg := Registry{
		"tokens": EphemeralKVDefinition(EphemeralKVOptions{
			MaxKeys: 8,
			Now:     func() time.Time { return *clock.Load() },
		}),
	}
	m, err := NewManager(reg, pub, Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	callKV := func(method string, req ephemeralKVRequest) ephemeralKVResponse {
		t.Helper()
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := m.Invoke(t.Context(), &Request{
			Namespace: "tokens",
			ActorId:   "shard-1",
			Method:    method,
			Payload:   raw,
		})
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		var out ephemeralKVResponse
		if err := json.Unmarshal(resp.Payload, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	r := callKV("set_if_absent", ephemeralKVRequest{Key: "nonce", Value: []byte("otp-999"), TTLMS: 2000})
	if !r.Created {
		t.Fatal("expected created=true")
	}
	r = callKV("set_if_absent", ephemeralKVRequest{Key: "nonce", Value: []byte("otp-other"), TTLMS: 2000})
	if r.Created {
		t.Fatal("expected created=false on duplicate")
	}
	r = callKV("get", ephemeralKVRequest{Key: "nonce"})
	if !r.Found || string(r.Value) != "otp-999" {
		t.Fatalf("get = %+v", r)
	}
	r = callKV("get_and_delete", ephemeralKVRequest{Key: "nonce"})
	if !r.Found || string(r.Value) != "otp-999" {
		t.Fatalf("get_and_delete = %+v", r)
	}
	r = callKV("get", ephemeralKVRequest{Key: "nonce"})
	if r.Found {
		t.Fatalf("expected not found after get_and_delete, got %+v", r)
	}

	// Verify 0 Publisher calls and 0 files created in Options.Dir.
	if acquires.Load() != 0 {
		t.Fatalf("expected 0 publisher Acquire calls, got %d", acquires.Load())
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected 0 disk entries in %s, got %d", dir, len(entries))
	}
}
