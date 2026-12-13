package store

import (
	"math"
	"strings"
	"testing"
)

func TestActorKeys(t *testing.T) {
	k, err := NewActorKey("room", "../room/42")
	if err != nil {
		t.Fatal(err)
	}
	const path = "OTdVvDdg1sjz4iSkVFsPtg/Li4vcm9vbS80Mg"
	if k.Leader() != "meta/do/"+path+"/leader.json" || k.Alarm(16) != "meta/alarms/01/0210/"+path {
		t.Fatalf("unexpected keys: %s, %s", k.Leader(), k.Alarm(16))
	}
	for _, pair := range [][2]string{{"room", ""}, {"", "42"}} {
		if _, err := NewActorKey(pair[0], pair[1]); err == nil {
			t.Errorf("accepted empty identity: %q", pair)
		}
	}
	other, _ := NewActorKey("different", "../room/42")
	g, op := ID{1}, ID{2}
	log := k.Log(g, 1, 1, op)
	if k.Leader() == other.Leader() || !strings.HasPrefix(log, k.DataPrefix(g)) ||
		strings.HasPrefix(log, k.DataPrefix(ID{3})) || log == k.Log(g, 1, 1, ID{4}) {
		t.Fatal("namespace, generation or operation collision")
	}
}

func TestKeyOrder(t *testing.T) {
	k, _ := NewActorKey("ns", "a")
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
