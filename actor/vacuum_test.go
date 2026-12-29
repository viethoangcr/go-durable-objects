package actor

import (
	"context"
	"strconv"
	"testing"
	"time"
)

// Vacuum joins the publication of the write that made room for it, and leaves no
// memory charged. Without spare memory, the write goes on alone.
func TestVacuumSharesPublication(t *testing.T) {
	exec := func(query string) Method {
		return Method{Handle: func(ctx context.Context, turn *Turn, _ *Request) (*Response, error) {
			_, err := turn.SQL.ExecContext(ctx, query)
			return nil, err
		}}
	}
	for name, tc := range map[string]struct {
		window   time.Duration
		maxBytes int
		shrinks  bool
	}{
		"durable":         {0, 0, true},
		"write-behind":    {time.Millisecond, 0, true},
		"no spare memory": {0, vacuumReserve - 1, false},
	} {
		t.Run(name, func(t *testing.T) {
			sess := &wbSession{}
			m := manager(t, Registry{"test": {
				WriteBehindWindow: tc.window,
				Migrations:        []string{"CREATE TABLE t(id INTEGER PRIMARY KEY, x)"},
				Methods: map[string]Method{
					"fill": exec(`WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<500)
						INSERT INTO t(x) SELECT randomblob(4000) FROM n`),
					"trim":  exec("DELETE FROM t WHERE id%10<>0"),
					"touch": exec("UPDATE t SET x=1 WHERE id=10"),
				},
			}}, wbPub{sess}, Options{Admission: AdmissionOptions{MaxBytes: tc.maxBytes}})
			writes := []string{"fill", "fill", "trim", "touch", "touch", "touch", "touch"}
			for i, method := range writes {
				if _, err := m.Invoke(t.Context(), request(method, strconv.Itoa(i))); err != nil {
					t.Fatal(method, err)
				}
			}
			m.mu.Lock()
			a := m.actors[Key{"test", "one"}]
			m.mu.Unlock()
			// 1,000 pages were written and 100 are still used.
			if size := a.dbBytes.Load(); (size < 2<<20) != tc.shrinks {
				t.Errorf("database is %d bytes, want it smaller: %t", size, tc.shrinks)
			}
			m.Close()
			if m.bytes != 0 || a.bytes != 0 {
				t.Errorf("still charged: %d for the pod, %d for the actor", m.bytes, a.bytes)
			}
			// The first publication creates the empty database.
			if n := int(sess.publishes.Load()); tc.window == 0 && n != len(writes)+1 {
				t.Errorf("%d publications for %d writes", n, len(writes))
			}
		})
	}
}
