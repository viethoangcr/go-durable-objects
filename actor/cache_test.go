package actor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"testing/synctest"
	"time"
)

func until(t *testing.T, m *Manager, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		m.mu.Lock()
		ok := condition()
		m.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("cache did not settle")
}

func TestIdleCloseReopenAndEviction(t *testing.T) {
	var path string
	p := &instrumented{Publisher: NewVolatile(1 << 20), onAcquire: func(db string) { path = db }}
	m := manager(t, fixture(), p, Options{Cache: CacheOptions{IdleDBClose: 20 * time.Millisecond, IdleEvict: 500 * time.Millisecond}, Eviction: EvictionConfig{Policy: "static"}})
	expect(t, m, "add", "first", "1")
	until(t, m, func() bool { return m.open == 0 && len(m.actors) == 1 })
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path + "-wal"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("WAL after close: %v", err)
	}
	expect(t, m, "add", "second", "2")
	if p.acquisitions.Load() != 1 {
		t.Fatal("idle close released ownership")
	}
	until(t, m, func() bool { return m.disk == 0 && m.open == 0 && len(m.actors) == 0 })
	if _, err := os.Stat(filepath.Dir(path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("directory after eviction: %v", err)
	}
	expect(t, m, "get", "", "2")
	expect(t, m, "add", "first", "1")
}

// A directory that cannot be removed costs the bytes left in it, not the much larger
// reservation of an open database.
func TestUnremovableDirectoryKeepsItsSize(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	var dir string
	p := &instrumented{Publisher: NewVolatile(1 << 20), onAcquire: func(db string) { dir = filepath.Dir(db) }}
	m := manager(t, fixture(), p, Options{})
	expect(t, m, "add", "first", "1")
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	r := request("add", "")
	if !m.Evict(Key{Namespace: r.Namespace, ID: r.ActorId}) {
		t.Fatal("not evicted")
	}
	until(t, m, func() bool { return len(m.actors) == 0 })
	left, err := dirSize(dir)
	if err != nil || left == 0 {
		t.Fatal("nothing left behind", left, err)
	}
	if m.disk != left || m.actualDisk != left {
		t.Fatalf("charged %d, actual %d, want %d", m.disk, m.actualDisk, left)
	}
}

func TestHandlePressureAndLostWorkingCopy(t *testing.T) {
	var paths []string
	p := &instrumented{Publisher: NewVolatile(1 << 20), onAcquire: func(db string) { paths = append(paths, db) }}
	m := manager(t, fixture(), p, Options{Cache: CacheOptions{MaxOpenDBs: 1}})
	expect(t, m, "add", "first", "1")
	second := request("get", "")
	second.ActorId = "two"
	if _, err := m.Invoke(t.Context(), second); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("should wait for first close: %v", err)
	}
	until(t, m, func() bool { return m.open == 0 })
	if _, err := m.Invoke(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(paths[0]); err != nil {
		t.Fatal(err)
	}
	if !m.Evict(Key{"test", "two"}) {
		t.Fatal("second actor not idle")
	}
	if _, err := m.Invoke(t.Context(), request("get", "")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("trusted missing working copy: %v", err)
	}
	expect(t, m, "get", "", "1")
}

func TestRestoreReservationsPinLoadingActors(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	p := &instrumented{Publisher: NewVolatile(1 << 20), onAcquire: func(string) {
		started <- struct{}{}
		<-release
	}}
	m := manager(t, fixture(), p, Options{Cache: CacheOptions{DiskHigh: maxWorkingSet}, Eviction: EvictionConfig{Policy: "static"}})
	var results []<-chan result
	for _, id := range []string{"one", "two"} {
		req := request("add", "key")
		req.ActorId = id
		results = append(results, invokeAsync(t.Context(), m, req))
		await(t, started)
	}
	req := request("get", "")
	req.ActorId = "three"
	_, err := m.Invoke(t.Context(), req)
	close(release)
	if !errors.Is(err, ErrOverloaded) || p.acquisitions.Load() != 2 {
		t.Fatalf("unreserved restore: %v", err)
	}
	for _, result := range results {
		if r := await(t, result); r.err != nil || string(r.response.Payload) != "1" {
			t.Fatal(r)
		}
	}
}

func TestDiskPressureReclaimsToLowWater(t *testing.T) {
	m := manager(t, fixture(), NewVolatile(8<<20), Options{
		Cache:    CacheOptions{DiskHigh: maxWorkingSet, DiskLow: 300 << 20},
		Eviction: EvictionConfig{Policy: "static"},
	})
	var loaded int
	for i := range 30 {
		req := request("add", "once")
		req.ActorId = strconv.Itoa(i)
		if _, err := m.Invoke(t.Context(), req); errors.Is(err, ErrOverloaded) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		loaded++
	}
	if loaded < 4 || loaded == 30 {
		t.Fatalf("unexpected pressure at %d actors", loaded)
	}
	until(t, m, func() bool {
		return m.disk <= m.opts.Cache.DiskLow && len(m.actors) < loaded &&
			m.actors[Key{"test", "0"}] == nil && m.actors[Key{"test", strconv.Itoa(loaded - 1)}] != nil
	})
	req := request("get", "")
	req.ActorId = "0"
	if got, err := m.Invoke(t.Context(), req); err != nil || string(got.GetPayload()) != "1" {
		t.Fatalf("evicted actor: %v, %v", got, err)
	}
}

func TestCallDuringIdleClose(t *testing.T) {
	var path string
	p := &instrumented{Publisher: NewVolatile(8 << 20), onAcquire: func(db string) { path = db }}
	m := manager(t, fixture(), p, Options{})
	for i := 1; i <= 64; i++ {
		m.mu.Lock()
		if a := m.actors[Key{"test", "one"}]; a != nil && a.open && a.idle() {
			a.requestClose()
		}
		m.mu.Unlock()
		if i%2 == 0 {
			time.Sleep(50 * time.Microsecond) // let the close start
		}
		expect(t, m, "add", strconv.Itoa(i), strconv.Itoa(i))
		until(t, m, func() bool { // an open database holds one slot, a closed one none
			a := m.actors[Key{"test", "one"}]
			_, err := os.Stat(path + "-wal")
			return !a.closing && a.open == (err == nil) && a.open == (m.open == 1)
		})
	}
}

type slowRelease struct{ Publisher }

func (p slowRelease) Acquire(ctx context.Context, key Key, path string, maxSchema uint32) (Session, Head, error) {
	s, head, err := p.Publisher.Acquire(ctx, key, path, maxSchema)
	return slowSession{s}, head, err
}

type slowSession struct{ Session }

func (s slowSession) Close(ctx context.Context) error {
	time.Sleep(time.Second)
	return s.Session.Close(ctx)
}

func TestCallWaitsForIdleEviction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := manager(t, fixture(), slowRelease{NewVolatile(1 << 20)}, Options{})
		expect(t, m, "add", "first", "1")
		go m.Evict(Key{"test", "one"})
		synctest.Wait() // the release is in progress
		expect(t, m, "add", "second", "2")
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.bytes != 0 {
			t.Fatal("the waiting call is still charged", m.bytes)
		}
	})
}

// The release takes longer than MaxWait.
func TestWaitForIdleEvictionIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const wait = time.Second / 2
		m := manager(t, fixture(), slowRelease{NewVolatile(1 << 20)},
			Options{Admission: AdmissionOptions{MaxRequests: 1, MaxWait: wait}})
		expect(t, m, "add", "first", "1")
		go m.Evict(Key{"test", "one"})
		synctest.Wait()
		start := time.Now()
		waiting := invokeAsync(t.Context(), m, request("add", "second"))
		synctest.Wait()
		if _, err := m.Invoke(t.Context(), request("add", "third")); !errors.Is(err, ErrOverloaded) || time.Since(start) != 0 {
			t.Fatal("call over the limit", err, time.Since(start))
		}
		if r := <-waiting; !errors.Is(r.err, ErrOverloaded) || time.Since(start) != wait {
			t.Fatal("call after MaxWait", r.err, time.Since(start))
		}
	})
}

func TestRaceEvictionWithInvocation(t *testing.T) {
	m := manager(t, fixture(), NewVolatile(8<<20), Options{Cache: CacheOptions{MaxActors: 1}})
	for i := 1; i <= 32; i++ {
		key := strconv.Itoa(i)
		done := make(chan bool, 1)
		go func() { done <- m.Evict(Key{"test", "one"}) }()
		r, err := m.Invoke(t.Context(), request("add", key))
		await(t, done)
		if err != nil || string(r.Payload) != key {
			t.Fatal("failed, lost or repeated mutation", i, r, err)
		}
		expect(t, m, "add", key, key)
	}
}

func TestPressureDoesNotDropPendingCommit(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	p := &instrumented{Publisher: NewVolatile(1 << 20)}
	p.publish = func(context.Context, Head, Head) error {
		close(started)
		<-release
		return nil
	}
	m := manager(t, fixture(), p, Options{Cache: CacheOptions{MaxActors: 1}})
	done := invokeAsync(t.Context(), m, request("add", "first"))
	await(t, started)
	req := request("get", "")
	req.ActorId = "two"
	_, err := m.Invoke(t.Context(), req)
	close(release)
	if !errors.Is(err, ErrOverloaded) || await(t, done).err != nil {
		t.Fatal("pending commit did not pin actor")
	}
	if _, err := m.Invoke(t.Context(), req); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("reused slot before eviction: %v", err)
	}
	until(t, m, func() bool { return len(m.actors) == 0 })
	expect(t, m, "get", "", "1")
}

func TestRetriesWaitForPendingReclamation(t *testing.T) {
	fill := func(t *testing.T) (*Manager, *volatile) {
		p := NewVolatile(8 << 20).(*volatile)
		m := manager(t, fixture(), p, Options{Cache: CacheOptions{MaxActors: 4, MaxOpenDBs: 4}})
		for i := range 4 {
			req := request("get", "")
			req.ActorId = strconv.Itoa(i)
			if _, err := m.Invoke(t.Context(), req); err != nil {
				t.Fatal(err)
			}
		}
		return m, p
	}
	t.Run("actor", func(t *testing.T) {
		m, p := fill(t)
		p.mu.Lock() // block release
		defer p.mu.Unlock()
		for range 4 {
			if _, err := m.Invoke(t.Context(), request("get", "")); !errors.Is(err, ErrOverloaded) {
				t.Fatalf("reused unreleased slot: %v", err)
			}
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		for key, a := range m.actors {
			if a.closed != (key.ID == "0") {
				t.Fatalf("actor %v: drained=%t", key, a.closed)
			}
		}
	})
	t.Run("handle", func(t *testing.T) {
		m, _ := fill(t)
		m.mu.Lock() // prevent accounting the completed close
		defer m.mu.Unlock()
		next := &instance{m: m}
		for range 4 {
			if next.claimSlot() {
				t.Fatal("reused a handle before close")
			}
		}
		for key, a := range m.actors {
			if a.closing != (key.ID == "0") {
				t.Fatalf("actor %v: closing=%t", key, a.closing)
			}
		}
	})
}
