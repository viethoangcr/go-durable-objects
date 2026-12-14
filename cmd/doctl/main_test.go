package main

import (
	"strings"
	"testing"
)

func TestExportArguments(t *testing.T) {
	for _, raw := range []string{"", "show x y -o z", "export x y", "export x y -o z extra", "export x y -o a -o b",
		"export x y --at-txid 0 -o z", "export x y --at-txid -1 -o z", "export x y --at-time yesterday -o z",
		"export x y --at-time 2026-12-14T01:02:03Z --at-txid 3 -o z", "export x y --at-txid 4 --at-txid 5 -o z"} {
		if _, _, _, err := parse(strings.Fields(raw)); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
	key, at, path, err := parse(strings.Fields("export room a/b -o db.sqlite --at-txid 17"))
	if err != nil || key.Namespace != "room" || key.ID != "a/b" || at.TXID != 17 || path != "db.sqlite" {
		t.Fatalf("bad export: %v %v %q %v", key, at, path, err)
	}
	_, at, _, err = parse(strings.Fields("export room a/b --at-time 2026-12-14T03:00:00.123456789+07:00 -o db.sqlite"))
	if err != nil || at.Time.Nanosecond() != 123456789 {
		t.Fatal(at, err)
	}
}
