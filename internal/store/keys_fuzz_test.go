package store

import (
	"strings"
	"testing"
)

func FuzzParseDataKey(f *testing.F) {
	k, err := NewActorKey("v1/", "room", "a/b")
	if err != nil {
		f.Fatal(err)
	}
	g, op := ID{1}, ID{2}
	snapshot := k.Snapshot(g, 3, 17, op)
	for _, seed := range []string{
		k.Leader(), k.Log(g, 3, 17, op), snapshot,
		strings.TrimSuffix(snapshot, "ltx") + ".idx",
		strings.TrimSuffix(snapshot, "ltx") + ".ack",
		"", k.Leader() + "/", strings.Replace(snapshot, op.String(), "../x", 1),
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, key string) {
		d, ok := ParseDataKey(key)
		if !ok {
			return
		}
		if d.Epoch == 0 || d.TXID == 0 || d.Generation == (ID{}) {
			t.Fatalf("zero field in parsed data key %q: %+v", key, d)
		}
		if !strings.HasPrefix(key, d.Actor.DataPrefix(d.Generation)) {
			t.Fatalf("key %q outside actor data prefix %q", key, d.Actor.DataPrefix(d.Generation))
		}
		if d.Snapshot && d.Extension == "json" || !d.Snapshot && d.Extension == "idx" {
			t.Fatalf("incompatible extension in parsed data key %q", key)
		}
	})
}

func FuzzParseHint(f *testing.F) {
	k, err := NewActorKey("v1/", "room", "a")
	if err != nil {
		f.Fatal(err)
	}
	g, n := ID{1}, ID{2}
	for _, seed := range []string{k.Hint(16, g, n), k.Hint(16, ID{}, n), k.Alarm(16), "", k.Hint(16, g, n) + "/x"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, key string) {
		h, ok := ParseHint(key)
		if !ok {
			return
		}
		if h.ID == "" || h.Generation == (ID{}) || !strings.HasPrefix(key, "meta/alarms/") {
			t.Fatalf("invalid parsed hint %q: %+v", key, h)
		}
	})
}
