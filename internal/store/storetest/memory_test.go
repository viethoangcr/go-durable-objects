package storetest

import (
	"errors"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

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
