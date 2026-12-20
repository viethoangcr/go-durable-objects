package eviction

import (
	"testing"
	"time"
)

func TestStaticPolicyPicksOldestEligible(t *testing.T) {
	now := time.Unix(1000, 0)
	pol, err := NewPolicy(PolicyStatic, Capacity{MaxActors: 8}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	entries := []*Entry{
		{ID: 1, Open: true, AdmitTime: now, LastAccess: now.Add(-2 * time.Minute)},
		{ID: 2, Open: true, AdmitTime: now, LastAccess: now.Add(-5 * time.Minute)},
		{ID: 3, Open: true, AdmitTime: now, LastAccess: now.Add(-9 * time.Minute), Dirty: true},
	}
	for _, e := range entries {
		pol.OnAdmit(e, now)
	}
	if got := pol.PickVictimT1(now, 0, nil); got == nil || got.ID != 2 {
		t.Fatalf("PickVictimT1 = %v, want oldest eligible ID 2", got)
	}
	pol.OnEvictT2(entries[1], now)
	if got := pol.PickVictimT1(now, 0, nil); got == nil || got.ID != 1 {
		t.Fatalf("PickVictimT1 after eviction = %v, want ID 1", got)
	}
	if got := pol.PickVictimT2(now, 0, false, nil); got == nil || got.ID != 1 {
		t.Fatalf("PickVictimT2 = %v, want ID 1", got)
	}
}
