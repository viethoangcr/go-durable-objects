package main

import (
	"strings"
	"testing"
)

func TestCheck(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	const writes = `{"client":"w","actor":"a","key":"1","status":200,"value":1,"call":1,"return":2}
{"client":"w","actor":"a","key":"2","status":503,"value":0,"call":3,"return":4}
`
	for _, last := range []string{
		`{"client":"r","actor":"a","key":"","status":200,"value":1,"call":5,"return":6}`,
		`{"client":"r","actor":"a","key":"","status":200,"value":2,"call":5,"return":6}`,
		`{"client":"r","actor":"a","key":"","status":0,"value":0,"call":5,"return":0}`,
	} {
		if n, err := check(strings.NewReader(writes + last)); n != 3 || err != nil {
			t.Errorf("%s: %d %v", last, n, err)
		}
	}
	stale := `{"client":"r","actor":"a","key":"","status":200,"value":0,"call":5,"return":6}`
	if _, err := check(strings.NewReader(writes + stale)); err == nil || !strings.Contains(err.Error(), "timeline: ") {
		t.Errorf("stale read: %v", err)
	}
	if _, err := check(strings.NewReader(writes + `{"client"`)); err == nil {
		t.Error("truncated history passed")
	}
}
