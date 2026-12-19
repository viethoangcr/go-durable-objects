package store_test

import (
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
