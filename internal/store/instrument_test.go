package store_test

import (
	"errors"
	"io"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

func TestInstrumentedStoreAndEarlyStopWalk(t *testing.T) {
	ctx := telemetry.WithPurpose(t.Context(), "publish")
	mem := storetest.New(time.Now)
	inst := store.Instrumented("test", mem)

	v, ok, err := inst.PutIfAbsent(ctx, "a", []byte("one"))
	if err != nil || !ok || v == "" {
		t.Fatalf("put a: %v %v %v", v, ok, err)
	}
	if _, ok, err := inst.PutIfAbsent(ctx, "b", []byte("two")); err != nil || !ok {
		t.Fatalf("put b: %v %v", ok, err)
	}
	if body, _, err := inst.Get(ctx, "a"); err != nil || string(body) != "one" {
		t.Fatalf("get a: %q %v", body, err)
	}
	var seen int
	if err := inst.Walk(ctx, "", func(store.ObjectMeta) error {
		seen++
		return store.ErrStopWalk
	}); err != nil || seen != 1 {
		t.Fatalf("early stop walk: seen=%d err=%v", seen, err)
	}
	c := inst.Counts()
	if c.Puts != 2 || c.Gets != 1 || c.Lists != 1 || c.BytesWritten != 6 || c.BytesRead != 3 {
		t.Fatalf("unexpected counts: %+v", c)
	}
}

// A store without streaming reads is still readable through InstrumentedStore.
func TestInstrumentedStoreOpenFallsBackToGet(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	want, ok, err := mem.PutIfAbsent(ctx, "a", []byte("one"))
	if err != nil || !ok {
		t.Fatalf("put: %v %v", ok, err)
	}
	inst := store.Instrumented("test", mem)
	r, v, err := inst.Open(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(r)
	if err != nil || r.Close() != nil || string(body) != "one" || v != want {
		t.Fatalf("open: body=%q version=%q want=%q err=%v", body, v, want, err)
	}
	if c := inst.Counts(); c.Gets != 1 || c.BytesRead != 3 {
		t.Fatalf("counts: %+v", c)
	}
	if r, _, err := inst.Open(ctx, "missing"); r != nil || !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("open missing: %v %v", r, err)
	}
}

func TestInstrumentedStoreOpenRangeAndVerifiedSnapshot(t *testing.T) {
	ctx := t.Context()
	mem := storetest.New(time.Now)
	instPlain := store.Instrumented("test", mem)
	if instPlain.SupportsRange() {
		t.Fatal("expected SupportsRange() == false for plain Memory")
	}
	if _, err := instPlain.OpenRange(ctx, "a", 0, 2); !errors.Is(err, store.ErrRangeUnsupported) {
		t.Fatalf("expected ErrRangeUnsupported, got %v", err)
	}
	if _, ok, err := mem.PutIfAbsent(ctx, "data/do/x/snapshot/1.ltx", []byte("abcdef")); err != nil || !ok {
		t.Fatalf("seed put: %v %v", ok, err)
	}
	instStream := store.Instrumented("test", storetest.Streaming{Memory: mem})
	if !instStream.SupportsRange() {
		t.Fatal("expected SupportsRange() == true for Streaming")
	}
	rc, err := instStream.OpenRange(ctx, "data/do/x/snapshot/1.ltx", 2, 3)
	if err != nil {
		t.Fatalf("OpenRange: %v", err)
	}
	got, err := io.ReadAll(rc)
	if err != nil || rc.Close() != nil || string(got) != "cde" {
		t.Fatalf("OpenRange got=%q err=%v", got, err)
	}
	if c := instStream.Counts(); c.Gets != 1 || c.BytesRead != 3 {
		t.Fatalf("counts: %+v", c)
	}
}
