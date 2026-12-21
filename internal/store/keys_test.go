package store

import (
	"math"
	"strings"
	"testing"
)

func TestActorKeys(t *testing.T) {
	k, err := NewActorKey("v1/", "room", "../room/42")
	if err != nil {
		t.Fatal(err)
	}
	const path = "OTdVvDdg1sjz4iSkVFsPtg/Li4vcm9vbS80Mg"
	if k.Leader() != "meta/do/"+path+"/leader.json" || k.Alarm(16) != "meta/alarms/01/0210/"+path {
		t.Fatalf("unexpected keys: %s, %s", k.Leader(), k.Alarm(16))
	}
	for _, pair := range [][2]string{{"room", ""}, {"", "42"}} {
		if _, err := NewActorKey("v1/", pair[0], pair[1]); err == nil {
			t.Errorf("accepted empty identity: %q", pair)
		}
	}
	other, _ := NewActorKey("v1/", "different", "../room/42")
	g, op := ID{1}, ID{2}
	log := k.Log(g, 1, 1, op)
	if k.Leader() == other.Leader() || !strings.HasPrefix(log, k.DataPrefix(g)) ||
		strings.HasPrefix(log, k.DataPrefix(ID{3})) || log == k.Log(g, 1, 1, ID{4}) {
		t.Fatal("namespace, generation or operation collision")
	}
}

func TestActorKeySizeLimit(t *testing.T) {
	const prefix = "é/v1/"
	id := strings.Repeat("a", 652)
	k, err := NewActorKey(prefix, "room", id)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(prefix + k.Snapshot(ID{}, 0, 0, ID{})); n != 1024 {
		t.Fatalf("expected a boundary snapshot, got %d bytes", n)
	}
	for _, pair := range [][2]string{{prefix, id + "x"}, {"x" + prefix, id}, {"v1/", strings.Repeat("a", 690)}} {
		if _, err := NewActorKey(pair[0], "room", pair[1]); err == nil {
			t.Errorf("accepted oversized data key with %d-byte prefix and %d-byte ID", len(pair[0]), len(pair[1]))
		}
	}
}

func TestKeyOrder(t *testing.T) {
	k, _ := NewActorKey("v1/", "ns", "a")
	g, op := ID{1}, ID{2}
	for _, n := range []uint64{0, 15, 255, 1<<32 - 1, math.MaxUint64 - 1} {
		if k.Alarm(n) >= k.Alarm(n+1) ||
			k.Log(g, 1, n, op) >= k.Log(g, 1, n+1, op) ||
			k.Log(g, n, 1, op) <= k.Log(g, n+1, 1, op) ||
			k.Snapshot(g, 1, n, op) <= k.Snapshot(g, 1, n+1, op) {
			t.Errorf("incorrect ordering at %d", n)
		}
	}
}

func TestCollectionCandidates(t *testing.T) {
	k, _ := NewActorKey("v1/", "ns", "a/b")
	g, op := NewID(), NewID()
	key := k.Snapshot(g, 3, 17, op)
	for _, valid := range []string{key, strings.TrimSuffix(key, "ltx") + "idx", k.Log(g, 3, 17, op)} {
		d, ok := ParseDataKey(valid)
		if !ok || d.Actor != k || d.Generation != g || d.Epoch != 3 || d.TXID != 17 {
			t.Fatalf("bad parse: %s %+v", valid, d)
		}
	}
	for _, invalid := range []string{k.Leader(), key + "/", key + ".tmp", strings.TrimSuffix(key, "ltx") + "json",
		strings.Replace(key, "snapshot", "other", 1), strings.Replace(key, op.String(), "../x", 1), k.Log(g, 3, 0, op)} {
		if _, ok := ParseDataKey(invalid); ok {
			t.Fatal("unsafe deletion candidate", invalid)
		}
	}
}

func TestParseDrainNotice(t *testing.T) {
	id := NewID()
	for _, suffix := range []string{".draining", ".cordoned"} {
		if got, ok := ParseDrainNotice("meta/nodes/" + id.String() + suffix); !ok || got != id {
			t.Fatalf("expected valid %s notice, got %v %v", suffix, got, ok)
		}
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

func TestBlobKeys(t *testing.T) {
	k, err := NewActorKey("v1/", "docs", "doc/1")
	if err != nil {
		t.Fatal(err)
	}
	gen := NewID()
	sumHex := strings.Repeat("ab", 32)
	key := k.Blob(gen, 7, sumHex)
	if !strings.HasPrefix(key, k.BlobPrefix(gen)) || !strings.HasPrefix(key, k.ActorBlobPrefix()) {
		t.Fatalf("blob key missing prefix: %s", key)
	}
	bk, ok := ParseBlobKey(key)
	if !ok || bk.Actor != k || bk.Generation != gen || bk.Epoch != 7 {
		t.Fatalf("ParseBlobKey failed: key=%s bk=%+v ok=%v", key, bk, ok)
	}
	for _, bad := range []string{
		k.Leader(),
		k.Blob(ID{}, 7, sumHex),
		k.Blob(gen, 0, sumHex),
		k.Blob(gen, 7, strings.ToUpper(sumHex)),
		k.Blob(gen, 7, "short"),
		strings.Replace(key, "blobs/", "data/do/", 1),
		key + "/extra",
		k.Blob(gen, 7, strings.Repeat("ab", 31)+"../"),
		k.BlobPrefix(gen) + ".retired",
	} {
		if _, ok := ParseBlobKey(bad); ok {
			t.Errorf("ParseBlobKey accepted invalid key %q", bad)
		}
	}
}
