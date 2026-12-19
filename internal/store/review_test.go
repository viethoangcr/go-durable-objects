package store

import (
	"testing"
)

func TestParseDrainNotice(t *testing.T) {
	id := NewID()
	if got, ok := ParseDrainNotice("meta/nodes/" + id.String() + ".draining"); !ok || got != id {
		t.Fatalf("expected valid drain notice, got %v %v", got, ok)
	}
	for _, bad := range []string{
		"meta/nodes/" + id.String() + ".json",
		"meta/nodes/not-a-uuid.draining",
		"meta/peers/" + id.String() + ".draining",
		"data/do/x.draining",
	} {
		if _, ok := ParseDrainNotice(bad); ok {
			t.Fatalf("should reject %q", bad)
		}
	}
}

func TestHintShardedAndParseHint(t *testing.T) {
	k, err := NewActorKey("v1/", "counter", "actor-1")
	if err != nil {
		t.Fatal(err)
	}
	gen, nonce := NewID(), NewID()
	for _, shards := range []int{1, 4, 8, 16} {
		hint := k.HintSharded(12345, gen, nonce, shards)
		h, ok := ParseHint(hint)
		if !ok {
			t.Fatalf("ParseHint failed for shards=%d key=%s", shards, hint)
		}
		if h.Actor != k || h.Generation != gen || h.Millis != 12345 {
			t.Fatalf("unexpected parsed hint for shards=%d: %+v", shards, h)
		}
	}
	if _, ok := ParseHint("meta/alarms/ff/0000000000003039/ns/id/" + gen.String() + "-" + nonce.String()); ok {
		t.Fatal("expected invalid shard ff to fail ParseHint")
	}
}
