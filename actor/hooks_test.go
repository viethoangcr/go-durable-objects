package actor

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func hooked(edit func(*Definition)) Registry {
	reg := ephemeralFixture()
	def := reg["test"]
	edit(&def)
	reg["test"] = def
	return reg
}

func TestLifecycleHooks(t *testing.T) {
	var log []string
	m := manager(t, hooked(func(d *Definition) {
		d.OnActivate = func(_ context.Context, key Key, state any) error {
			log = append(log, "activate "+key.ID)
			*state.(*int) = 10
			return nil
		}
		d.OnDeactivate = func(_ context.Context, key Key, state any) {
			if *state.(*int) == 11 {
				log = append(log, "deactivate "+key.ID)
			}
			panic("contained")
		}
	}), noAcquire{t}, Options{})
	expect(t, m, "add", "", "11")
	if !m.Evict(Key{"test", "one"}) {
		t.Fatal("actor not evictable")
	}
	expect(t, m, "add", "", "11")
	if _, err := m.Invoke(t.Context(), &Request{Namespace: "test", ActorId: "one", Method: "add", Payload: []byte("abort")}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("abort = %v", err)
	}
	m.Close() // waits for the aborted actor
	want := []string{"activate one", "deactivate one", "activate one"}
	if !slices.Equal(log, want) { // the abort left 12, so the last hook logs nothing
		t.Fatalf("hooks ran as %q, want %q", log, want)
	}
}

func TestOnActivateFailure(t *testing.T) {
	for name, hook := range map[string]func() error{
		"error": func() error { return errors.New("test") },
		"panic": func() error { panic("test") },
	} {
		t.Run(name, func(t *testing.T) {
			fail := true
			m := manager(t, hooked(func(d *Definition) {
				d.OnActivate = func(context.Context, Key, any) error {
					if fail {
						return hook()
					}
					return nil
				}
				d.OnDeactivate = func(context.Context, Key, any) {
					if fail {
						t.Error("deactivated an actor that never activated")
					}
				}
			}), noAcquire{t}, Options{})
			if _, err := m.Invoke(t.Context(), request("add", "")); !errors.Is(err, ErrUnavailable) {
				t.Fatalf("invoke = %v", err)
			}
			fail = false
			expect(t, m, "add", "", "1") // the next call activates afresh
		})
	}
}

// A hook waiting on its context must not hold up Close.
func TestOnActivateDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		m := manager(t, hooked(func(d *Definition) {
			d.OnActivate = func(ctx context.Context, _ Key, _ any) error {
				close(entered)
				<-ctx.Done()
				return ctx.Err()
			}
		}), noAcquire{t}, Options{})
		done := invokeAsync(t.Context(), m, request("add", ""))
		<-entered
		start := time.Now()
		m.Close()
		if took := time.Since(start); took > m.opts.Admission.MaxPendingAge {
			t.Fatalf("Close took %v", took)
		}
		if r := <-done; r.err == nil {
			t.Fatal("call succeeded without activation")
		}
	})
}
