package durable

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/diskbudget"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// A restore asks for disk space before it writes the database, and a refusal
// reaches the actor manager unchanged and leaves the actor intact.
func TestRestoreAsksForDiskSpace(t *testing.T) {
	st := storetest.New(time.Now)
	p := node(t, st, 20*time.Second)
	m := manager(t, p, 1)
	expect(t, m, "one", "1")
	m.Close()

	refused := errors.New("no space")
	var asked int64
	ctx := diskbudget.With(t.Context(), func(size int64) error { asked = size; return refused })
	dir := t.TempDir()
	if _, _, err := p.Acquire(ctx, testKey, filepath.Join(dir, "db"), 1); !errors.Is(err, refused) || asked < 4096 {
		t.Fatalf("Acquire = %v after asking for %d bytes", err, asked)
	}
	if left, _ := filepath.Glob(filepath.Join(dir, "*")); len(left) != 0 {
		t.Fatal("refused restore left", left)
	}
	expect(t, manager(t, p, 1), "two", "2")
}
