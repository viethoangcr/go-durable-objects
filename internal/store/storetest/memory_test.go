package storetest

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestMemoryOperationsAndStreaming(t *testing.T) {
	ctx := t.Context()
	m := New(time.Now)

	v1, ok, err := m.PutIfAbsent(ctx, "a/1", []byte("one"))
	if err != nil || !ok || v1 == "" {
		t.Fatalf("PutIfAbsent: v=%q ok=%v err=%v", v1, ok, err)
	}
	if _, ok, err := m.PutIfAbsent(ctx, "a/1", []byte("dup")); err != nil || ok {
		t.Fatalf("duplicate PutIfAbsent: ok=%v err=%v", ok, err)
	}
	v2, ok, err := m.PutIfMatch(ctx, "a/1", []byte("two"), v1)
	if err != nil || !ok || v2 == v1 {
		t.Fatalf("PutIfMatch: v=%q ok=%v err=%v", v2, ok, err)
	}
	if _, ok, err := m.PutIfMatch(ctx, "a/1", []byte("stale"), v1); err != nil || ok {
		t.Fatalf("stale PutIfMatch: ok=%v err=%v", ok, err)
	}
	r, vOpen, err := Streaming{m}.Open(ctx, "a/1")
	if err != nil || vOpen != v2 {
		t.Fatalf("Open: v=%q err=%v", vOpen, err)
	}
	got, _ := io.ReadAll(r)
	r.Close()
	if string(got) != "two" {
		t.Fatalf("Open body: %q", got)
	}
	if ok, err := m.PutSnapshot(ctx, "a/2", bytes.NewReader([]byte("snap")), 4); err != nil || !ok {
		t.Fatalf("PutSnapshot: ok=%v err=%v", ok, err)
	}
	var walked int
	if err := m.Walk(ctx, "a/", func(store.ObjectMeta) error {
		walked++
		return store.ErrStopWalk
	}); err != nil || walked != 1 {
		t.Fatalf("Walk stop: walked=%d err=%v", walked, err)
	}
	if err := m.DeleteImmutable(ctx, "a/2"); err != nil {
		t.Fatalf("DeleteImmutable: %v", err)
	}
	if _, _, err := m.Get(ctx, "a/2"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}

func TestFaultStoreVerdicts(t *testing.T) {
	ctx := t.Context()
	var mode Verdict
	fs := &FaultStore{
		Memory: New(time.Now),
		Decide: func(string, string) Verdict { return mode },
	}
	mode = FailBefore
	if _, ok, err := fs.PutIfAbsent(ctx, "k", []byte("v1")); err == nil || ok {
		t.Fatalf("FailBefore: ok=%v err=%v", ok, err)
	}
	mode = Apply
	if _, _, err := fs.Get(ctx, "k"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("FailBefore must not write: %v", err)
	}
	mode = Unknown
	if _, ok, err := fs.PutIfAbsent(ctx, "k", []byte("v1")); !errors.Is(err, store.ErrOutcomeUnknown) || ok {
		t.Fatalf("Unknown: ok=%v err=%v", ok, err)
	}
	mode = Apply
	body, v1, err := fs.Get(ctx, "k")
	if err != nil || string(body) != "v1" {
		t.Fatalf("Unknown must apply inner write: body=%q err=%v", body, err)
	}
	mode = FailAfter
	if _, ok, err := fs.PutIfMatch(ctx, "k", []byte("v2"), v1); err == nil || ok {
		t.Fatalf("FailAfter: ok=%v err=%v", ok, err)
	}
	mode = Apply
	body, _, err = fs.Get(ctx, "k")
	if err != nil || string(body) != "v2" {
		t.Fatalf("FailAfter must apply inner write: body=%q err=%v", body, err)
	}
}
