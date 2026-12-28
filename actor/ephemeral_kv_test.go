package actor

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestEphemeralKV(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		kv := NewEphemeralKV(EphemeralKVOptions{MaxKeys: 2, MaxValueBytes: 8, MaxTotalBytes: 12})
		set := func(key, value string, ttl time.Duration, want error) {
			t.Helper()
			if err := kv.Set(key, []byte(value), ttl); !errors.Is(err, want) {
				t.Fatalf("Set(%q) = %v, want %v", key, err, want)
			}
		}
		get := func(key, want string) {
			t.Helper()
			if v, ok := kv.Get(key); ok != (want != "") || string(v) != want {
				t.Fatalf("Get(%q) = %q, %v, want %q", key, v, ok, want)
			}
		}
		set("", "v", time.Second, ErrInvalid)
		set("a", "v", 0, ErrInvalid)
		set("a", "123456789", time.Second, ErrInvalid)

		set("a", "one", time.Second, nil)
		v, _ := kv.Get("a")
		v[0] = 'X' // callers get copies
		get("a", "one")
		if ok, err := kv.SetIfAbsent("a", []byte("two"), time.Second); ok || err != nil {
			t.Fatalf("SetIfAbsent on a live key = %v, %v", ok, err)
		}
		if _, err := kv.SetIfAbsent("a", []byte("two"), 0); !errors.Is(err, ErrInvalid) {
			t.Fatalf("SetIfAbsent without a TTL = %v", err)
		}

		// Limits hold, a refused write changes nothing, and expired keys make room.
		set("b", "1234567", time.Minute, nil) // 4 + 8 = 12 bytes
		set("a", "four", time.Second, ErrOverloaded)
		get("a", "one")
		set("c", "", time.Second, ErrOverloaded)
		time.Sleep(time.Second)
		set("c", "x", time.Minute, nil)
		get("a", "")
		if kv.bytes != 10 || len(kv.items) != 2 {
			t.Fatalf("holding %d bytes in %d keys", kv.bytes, len(kv.items))
		}

		// Every way out clears the stored value.
		replaced, taken := kv.items["b"].value, kv.items["c"].value
		set("b", "new", time.Minute, nil)
		if v, ok := kv.GetAndDelete("c"); !ok || string(v) != "x" {
			t.Fatalf("GetAndDelete = %q, %v", v, ok)
		}
		if _, ok := kv.GetAndDelete("c"); ok {
			t.Fatal("GetAndDelete worked twice")
		}
		cleared := kv.items["b"].value
		kv.Clear()
		for _, b := range [][]byte{replaced, taken, cleared} {
			if !bytes.Equal(b, make([]byte, len(b))) {
				t.Fatalf("value %q not cleared", b)
			}
		}
		if kv.bytes != 0 || kv.Delete("b") {
			t.Fatal("Clear left data")
		}
	})
}

func TestEphemeralKVDefinition(t *testing.T) {
	m := manager(t, Registry{"test": EphemeralKVDefinition(EphemeralKVOptions{MaxKeys: 1})}, noAcquire{t}, Options{})
	for _, step := range []struct {
		method, in, out string
		err             error
	}{
		{"get", `{"key":"n"}`, `{}`, nil},
		{"set_if_absent", `{"key":"n","value":"b3Rw","ttl_ms":60000}`, `{"created":true}`, nil},
		{"set_if_absent", `{"key":"n","value":"b3Rw","ttl_ms":60000}`, `{}`, nil},
		{"get", `{"key":"n"}`, `{"found":true,"value":"b3Rw"}`, nil},
		{"set", `{"key":"other","ttl_ms":60000}`, "", ErrOverloaded},
		{"set", `{"key":"n","ttl_ms":0}`, "", ErrInvalid},
		{"set", `{"key":"n","ttl_ms":9223372036854775807}`, "", ErrInvalid},
		{"set", `{"ttl_ms":1}`, "", ErrInvalid},
		{"set", `nope`, "", ErrInvalid},
		{"get_and_delete", `{"key":"n"}`, `{"found":true,"value":"b3Rw"}`, nil},
		{"get_and_delete", `{"key":"n"}`, `{}`, nil},
		{"set", `{"key":"n","value":"b3Rw","ttl_ms":60000}`, `{}`, nil},
		{"delete", `{"key":"n"}`, `{"deleted":true}`, nil},
	} {
		r, err := m.Invoke(t.Context(), &Request{Namespace: "test", ActorId: "one", Method: step.method, Payload: []byte(step.in)})
		if !errors.Is(err, step.err) || strings.TrimSpace(string(r.GetPayload())) != step.out {
			t.Fatalf("%s %s = %s, %v; want %s, %v", step.method, step.in, r.GetPayload(), err, step.out, step.err)
		}
	}
}
