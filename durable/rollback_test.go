package durable

import (
	"encoding/json/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// Also compiled against #7 by scripts/test-rollback.sh.
var configureCanary func(*Publisher)

func TestFormatRollback(t *testing.T) {
	phase := os.Getenv("ROLLBACK_PHASE")
	if phase == "" {
		t.Skip("run ./scripts/test-rollback.sh")
	}
	ctx := t.Context()
	path := os.Getenv("ROLLBACK_BUCKET")
	mem := storetest.New(time.Now)
	p := node(t, mem, 20*time.Second)
	if phase != "seed" {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var bucket map[string][]byte
		if err := json.Unmarshal(data, &bucket); err != nil {
			t.Fatal(err)
		}
		for key, b := range bucket {
			if _, ok, err := mem.PutIfAbsent(ctx, key, b); err != nil || !ok {
				t.Fatal(key, err)
			}
		}
	}
	if phase == "canary" || phase == "upgrade" {
		configureCanary(p)
	}
	m := manager(t, p, 1)
	switch phase {
	case "seed":
		for i := 1; i <= 512; i++ {
			n := strconv.Itoa(i)
			expect(t, m, n, n)
		}
	case "canary":
		expect(t, m, "", "512")
		// Span a maintenance tick and retry a key without a mutation.
		<-time.After(3 * time.Second)
		expect(t, m, "1", "1")
	case "rollback":
		expect(t, m, "", "512")
		expect(t, m, "512", "512")
	case "upgrade":
		expect(t, m, "513", "513")
		expect(t, m, "1", "1")
	default:
		t.Fatal("unrecognized phase")
	}
	m.Close()
	head, k := current(t, p)
	t.Logf("%s: snapshot=%d head=%d schema=%d", phase, head.Snapshot.Batch, head.Latest.Batch, head.Latest.Head.Schema)
	if phase == "upgrade" {
		if head.Snapshot.Batch != 513 || head.Latest.Batch != 514 {
			t.Fatal(head)
		}
		expect(t, manager(t, p, 1), "", "513")
		return
	}
	if head.Snapshot.Batch != 1 || head.Latest.Batch != 513 || head.Latest.Head.Schema != 1 {
		t.Fatal(head)
	}
	keys, err := mem.List(ctx, k.DataPrefix(head.Generation))
	if err != nil {
		t.Fatal(err)
	}
	bucket := make(map[string][]byte)
	for _, item := range keys {
		body, _, err := mem.Get(ctx, item.Key)
		if err != nil {
			t.Fatal(err)
		}
		bucket[item.Key] = body
	}
	bucket[k.Leader()], _, err = mem.Get(ctx, k.Leader())
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(bucket)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}
