package store

import (
	"math"
	"strings"
	"testing"
	"time"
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

func TestCleanupKeys(t *testing.T) {
	k, _ := NewActorKey("v1/", "ns", "a")
	var last string
	// LIST returns the first due first.
	for _, due := range []time.Time{time.Unix(0, 0), time.Unix(255, 0), time.Unix(256, 0), time.Unix(1<<33, 0)} {
		key := k.Cleanup(due)
		if got, at, ok := ParseCleanup(key); !ok || got != k || !at.Equal(due) || key <= last {
			t.Fatal(key, got, at, ok)
		}
		last = key
	}
	for _, bad := range []string{last + "/", strings.Replace(last, "cleanup", "alarms", 1), strings.Replace(last, "/09", "/0a", 1), k.Leader()} {
		if _, _, ok := ParseCleanup(bad); ok {
			t.Fatal("accepted", bad)
		}
	}
}

func TestKeyRules(t *testing.T) {
	k, _ := NewActorKey("v1/", "ns", "a")
	g, op := NewID(), NewID()
	log, snapshot := k.Log(g, 3, 17, op), k.Snapshot(g, 3, 17, op)
	node := strings.TrimSuffix(NodeKey(op), ".json")
	for _, tc := range []struct {
		key                 string
		deletable, snapshot bool
		max                 int64
	}{
		{log, true, false, MaxBatchBytes},
		{snapshot, true, true, MaxBatchBytes},
		{k.Segment(g, 3, 17, op), true, false, MaxBatchBytes},
		{strings.TrimSuffix(log, "ltx") + "ack", true, false, 16 << 10},
		{strings.TrimSuffix(snapshot, "ltx") + "idx", true, false, 16 << 10},
		{k.Hint(1, g, op), true, false, 16 << 10},
		{k.Cleanup(time.Unix(1, 0)), true, false, 16 << 10},
		{k.Cleanup(time.Unix(1, 0)) + "/x", false, false, 16 << 10},
		{node + ".draining", true, false, 16 << 10},
		{node + ".cordoned", true, false, 16 << 10},
		{ProbePrefix + g.String() + "/" + op.String(), true, false, 16 << 10},
		{ProbePrefix + g.String() + "/ord-" + op.String() + "/a", true, false, 16 << 10},
		{ProbePrefix + g.String() + "/ord-" + op.String() + "/c", false, false, 16 << 10},
		{ProbePrefix + g.String(), false, false, 16 << 10},
		{DeadNodeKey(op), false, false, 16 << 10},
		{k.Leader(), false, false, 128 << 10},
		{NodeKey(op), true, false, 16 << 10},
		{node + ".stopped", false, false, 16 << 10},
		{SchemaKey(NamespaceHash("ns")), false, false, 16 << 10},
		{"meta/alarms/00/unparsed", false, false, 16 << 10},
		{"data/other/x", false, false, 16 << 10},
		{"v1/data/do/x", false, false, 16 << 10},
		{"", false, false, 16 << 10},
	} {
		if d, s, n := Deletable(tc.key), IsSnapshot(tc.key), MaxObjectBytes(tc.key); d != tc.deletable || s != tc.snapshot || n != tc.max {
			t.Errorf("%q: deletable=%v snapshot=%v max=%d", tc.key, d, s, n)
		}
	}
	if k.NamespaceHash() != NamespaceHash("ns") {
		t.Errorf("NamespaceHash = %q", k.NamespaceHash())
	}
}
