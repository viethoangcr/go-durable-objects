package durable

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// This file plays one story of an actor again and again: writes, evictions, moves and
// cleanups. Each time, another request to the bucket goes wrong. After every change of
// the bucket, it reads nothing but the bucket, and checks each promise:
//
//   - the newest version restores, and is at least what a caller was told,
//   - after a delete or a new snapshot, every save restores until the window that it was
//     promised ends,
//   - a deleted actor stays deleted until it is used again,
//   - a reminder exists while there is something to clean,
//   - and in the end, only the newest version is left.
//
// A node keeps nothing that matters, so a crash at any moment leaves one of these states.
// Ten minutes stand for a window of some days.

var faults = []string{
	"fails", "lost", "reply lost", "crash before", "crash after", "outage before", "outage after",
	"leader blocked", "deletes refused", "stored damaged", "arrives late",
}

type story struct {
	windows  []time.Duration // the setting of each node in turn
	external bool            // each commit is its own object
	noAhead  bool            // the save that needs a segment writes it
	uploads  []time.Duration // how long each snapshot takes, in turn
	pause    time.Duration   // after each write
	cleanup  time.Duration   // how often another node cleans
	deletion int             // the actor is deleted after this write, and then used again
	fault    string
	at       int // the request that it hits: a change, or if negative, a read
	late     int // a late request arrives after this many more writes
	examine  func(b *promisedBucket)
}

func (s story) String() string {
	return fmt.Sprintf("windows=%v external=%v uploads=%v pause=%v deletion=%d, request %d %s, late=%d", s.windows, s.external, s.uploads, s.pause, s.deletion, s.at, s.fault, s.late)
}

// promisedBucket applies one change at a time and checks the bucket after it.
type promisedBucket struct {
	*storetest.Memory
	t             *testing.T
	story         story
	mu            sync.Mutex
	told          uint64 // the newest TXID that a caller was told about
	saves         map[uint64]save
	deleting      bool // the actor may be deleted
	snapshot      reference
	changes       int
	keys          []string // of the changes
	reads         int
	checks        int
	uploaded      int // snapshots
	broken        string
	late          func() // a request that is still on its way
	missed        bool   // it arrived after its reminder was used
	refuseDeletes bool
	damageNext    bool
}

type save struct {
	head  actor.Head
	at    time.Time
	until time.Time // the longest promise that covered it
}

func (b *promisedBucket) fail(format string, args ...any) {
	if b.broken == "" {
		b.broken = fmt.Sprintf(format, args...)
	}
}

func bucketReader(st store.Store, like *Publisher) *Publisher {
	return &Publisher{data: st, tel: like.tel, prefix: like.prefix, restores: make(chan struct{}, 1), clockError: r2ClockError}
}

func testActor() store.ActorKey {
	k, _ := store.NewActorKey("v1/", testKey.Namespace, testKey.ID)
	return k
}

func (b *promisedBucket) check(l *line, deleted bool) {
	ctx, k, r := context.Background(), testActor(), bucketReader(b.Memory, l.p)
	b.checks++
	m, _, err := r.read(ctx, k)
	if errors.Is(err, store.ErrNotFound) || err == nil && m.Latest.Batch == 0 {
		if b.told > 0 {
			b.fail("the actor is gone")
		}
		return
	}
	if err != nil {
		b.fail("leader.json: %v", err)
		return
	}
	if m.Deleted {
		if !b.deleting {
			b.fail("the actor is deleted")
		}
		b.told, b.saves, b.snapshot = 0, map[uint64]save{}, reference{}
		if unneeded, reminders := b.unneeded(m); len(unneeded) > 0 && reminders == 0 && !b.missed {
			b.fail("no reminder will clean the deleted %v", unneeded)
		}
		return
	}
	now, newest := time.Now(), uint64(m.Latest.Head.Pos.TXID)
	if newest < b.told {
		b.fail("newest is save %d, but %d was confirmed", newest, b.told)
	}
	if s, ok := b.saves[newest]; !ok {
		b.saves[newest] = save{m.Latest.Head, now, now.Add(l.p.window)}
	} else if s.head.Pos != m.Latest.Head.Pos {
		b.fail("save %d changed", newest)
	}
	if m.Owner == l.p.lease.node { // its window now covers what is still promised
		for n, s := range b.saves {
			if until := s.at.Add(l.p.window); now.Before(s.until) && until.After(s.until) {
				s.until = until
				b.saves[n] = s
			}
		}
	}
	if hint := m.Latest.Head.Alarm; hint != "" {
		if _, _, err := b.Get(ctx, hint); err != nil {
			b.fail("the alarm has no hint: %v", err)
		}
	}
	if unneeded, reminders := b.unneeded(m); reminders > 0 {
		b.missed = false
	} else if len(unneeded) > 0 && !b.missed {
		b.fail("no reminder will clean %v", unneeded)
	}
	if err := restoreTo(b.t.TempDir(), r, k, m); err != nil {
		b.fail("newest save %d: %v", newest, err)
	}
	if !deleted && m.Snapshot == b.snapshot {
		return // nothing that history needs has changed
	}
	b.snapshot = m.Snapshot
	for n, s := range b.saves {
		if n == newest || !now.Before(s.until) {
			continue
		}
		old, err := r.boundary(ctx, k, Point{TXID: ltx.TXID(n)}, now)
		if err == nil && old.Latest.Head.Pos != s.head.Pos {
			err = errWrongData
		}
		if err == nil {
			err = restoreTo(b.t.TempDir(), r, k, old)
		}
		if err != nil {
			b.fail("save %d of %d, %s old: %v", n, newest, now.Sub(s.at), err)
			return
		}
	}
}

// unused lists what a start of the actor does not read. Unlike unneeded, it does not ask
// the code that it tests. The log of a write that never ended stays until the next
// snapshot.
func (b *promisedBucket) unused(l *line) (unused []string, err error) {
	st := &readKeys{Memory: b.Memory, read: map[string]bool{}}
	r, k := bucketReader(st, l.p), testActor()
	m, _, err := r.read(context.Background(), k)
	if err == nil {
		err = restoreTo(b.t.TempDir(), r, k, m)
	}
	items, _ := b.Memory.List(context.Background(), k.AllData())
	for _, item := range items {
		d, _ := store.ParseDataKey(item.Key)
		snapshot := strings.TrimSuffix(item.Key, ".idx") + ".ltx"
		if !st.read[item.Key] && !st.read[snapshot] && (d.Snapshot || d.TXID <= uint64(m.Snapshot.Head.Pos.TXID)) {
			unused = append(unused, item.Key)
		}
	}
	return unused, err
}

// readKeys notes what is read.
type readKeys struct {
	*storetest.Memory
	mu   sync.Mutex
	read map[string]bool
}

func (r *readKeys) Get(ctx context.Context, key string) ([]byte, string, error) {
	r.mu.Lock()
	r.read[key] = true
	r.mu.Unlock()
	return r.Memory.Get(ctx, key)
}

// unneeded lists what the newest version does not use, except the log of a write that
// never ended: the next snapshot finds that one.
func (b *promisedBucket) unneeded(m manifest) (unneeded []string, reminders int) {
	items, _ := b.Memory.List(context.Background(), "")
	for _, item := range items {
		if strings.HasPrefix(item.Key, "meta/cleanup/") {
			reminders++
		}
		d, ok := store.ParseDataKey(item.Key)
		if ok && (d.Snapshot && m.pending(d) || !m.pending(d) && m.collectable(d, m.Snapshot)) {
			unneeded = append(unneeded, item.Key)
		}
	}
	return unneeded, reminders
}

var errWrongData = errors.New("wrong data")

// restoreTo succeeds only if the checksum of the whole file is the one of the save. It
// does not rely on the checks of the restore.
func restoreTo(dir string, r *Publisher, k store.ActorKey, m manifest) error {
	path := filepath.Join(dir, "db")
	defer os.Remove(path)
	s := session{p: r, key: k, m: m, tracker: new(ltxlog.Tracker)}
	if err := s.restore(context.Background(), path); err != nil {
		return err
	}
	if _, err := ltxlog.Open(path, m.Latest.Head.Pos); err != nil {
		return fmt.Errorf("%w: %w", errWrongData, err)
	}
	return nil
}

// line is the connection of one node to the bucket.
type line struct {
	*promisedBucket
	p             *Publisher
	cut           atomic.Bool
	down, blocked atomic.Int64 // until this time
}

// latency keeps the requests of a story in the same order each time.
const latency = time.Millisecond

var errCut = errors.New("the node is gone")

func (l *line) gone() bool { return l.cut.Load() || time.Now().UnixNano() < l.down.Load() }

// outage ends before the lease of the node does.
func (l *line) outage() { l.down.Store(time.Now().Add(9 * time.Second).UnixNano()) }

func isLeader(key string) bool { return strings.HasSuffix(key, "/leader.json") }

// readBack reports whether a node reads this object back before it uses it.
func readBack(key string) bool {
	return store.IsSnapshot(key) || strings.HasSuffix(key, ".idx") || strings.HasSuffix(key, ".seg")
}

// belongs reports whether key is an object of the actor, and not of a node.
func belongs(key string) bool {
	return strings.HasPrefix(key, "data/do/") || isLeader(key) ||
		strings.HasPrefix(key, "meta/cleanup/") || strings.HasPrefix(key, "meta/alarms/")
}

func (l *line) change(key string, deletes bool, apply func() (string, bool, error)) (string, bool, error) {
	time.Sleep(latency)
	// These happen in the background, next to a save.
	if deletes {
		time.Sleep(latency / 4)
	} else if strings.HasSuffix(key, ".seg") {
		time.Sleep(latency / 2)
	}
	b := l.promisedBucket
	if !belongs(key) {
		if l.gone() {
			return "", false, errCut
		}
		return apply()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if l.gone() {
		return "", false, errCut
	}
	do := func() (string, bool, error) {
		v, ok, err := apply()
		if ok && err == nil {
			b.check(l, deletes)
		}
		return v, ok, err
	}
	if isLeader(key) && time.Now().UnixNano() < l.blocked.Load() {
		return "", false, store.ErrOutcomeUnknown
	}
	b.changes++
	b.keys = append(b.keys, key)
	if b.changes == b.story.at {
		switch b.story.fault {
		case "fails":
			return "", false, errors.New("503")
		case "lost":
			return "", false, store.ErrOutcomeUnknown
		case "reply lost":
			_, _, _ = do()
			return "", false, store.ErrOutcomeUnknown
		case "crash after", "crash before":
			if b.story.fault == "crash after" {
				_, _, _ = do()
			}
			l.cut.Store(true)
			return "", false, errCut
		case "outage after", "outage before":
			if b.story.fault == "outage after" {
				_, _, _ = do()
			}
			l.outage()
			return "", false, store.ErrOutcomeUnknown
		case "leader blocked": // the bucket refuses one busy object and serves the others
			l.blocked.Store(time.Now().Add(40 * time.Second).UnixNano())
			return "", false, store.ErrOutcomeUnknown
		case "deletes refused":
			b.refuseDeletes = true
		case "stored damaged":
			b.damageNext = !deletes && b.told > 0
		case "arrives late":
			l.cut.Store(true)
			sent := time.Now()
			b.late = func() {
				b.missed = !deletes && time.Since(sent) > l.p.pace.margin
				_, _, _ = do()
			}
			return "", false, errCut
		}
	}
	if deletes && b.refuseDeletes {
		return "", false, errors.New("403")
	}
	return do()
}

func (l *line) Get(ctx context.Context, key string) ([]byte, string, error) {
	time.Sleep(latency)
	if l.gone() {
		return nil, "", errCut
	}
	if belongs(key) && (l.readFails() || isLeader(key) && time.Now().UnixNano() < l.blocked.Load()) {
		return nil, "", errors.New("503")
	}
	return l.Memory.Get(ctx, key)
}

func (l *line) readFails() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reads++
	return l.reads == -l.story.at
}

func (l *line) List(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
	if l.gone() {
		return nil, errCut
	}
	return l.Memory.List(ctx, prefix)
}

func (l *line) Walk(ctx context.Context, prefix string, f func(store.ObjectMeta) error) error {
	time.Sleep(latency)
	if l.gone() {
		return errCut
	}
	if strings.HasPrefix(prefix, "data/do/") && l.readFails() { // not for each list of reminders
		return errors.New("503")
	}
	return l.Memory.Walk(ctx, prefix, f)
}

func (l *line) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	return l.change(key, false, func() (string, bool, error) {
		if l.damageNext {
			l.damageNext = false
			body = append([]byte(nil), body...)
			body[len(body)/2] ^= 4
		}
		return l.Memory.PutIfAbsent(context.WithoutCancel(ctx), key, body)
	})
}

func (l *line) PutIfMatch(ctx context.Context, key string, body []byte, v string) (string, bool, error) {
	return l.change(key, false, func() (string, bool, error) {
		return l.Memory.PutIfMatch(context.WithoutCancel(ctx), key, body, v)
	})
}

func (l *line) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, n int64) (bool, error) {
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	raw, err := io.ReadAll(io.LimitReader(body, n))
	if err != nil {
		return false, err
	}
	l.mu.Lock()
	wait := l.story.uploads[l.uploaded%len(l.story.uploads)]
	l.uploaded++
	l.mu.Unlock()
	select {
	case <-time.After(wait): // writes, moves and cleanups happen meanwhile
	case <-ctx.Done():
		return false, ctx.Err()
	}
	_, ok, err := l.PutIfAbsent(ctx, key, raw)
	return ok, err
}

func (l *line) DeleteImmutable(ctx context.Context, key string) error {
	_, _, err := l.change(key, true, func() (string, bool, error) {
		return "", true, l.Memory.DeleteImmutable(context.WithoutCancel(ctx), key)
	})
	return err
}

// nobody leaves the cleanup to the story.
type nobody struct{}

func (nobody) OwnsAlarmShard(int) bool { return false }
func (nobody) OwnsGC() bool            { return false }

func (l *line) clean() {
	now := time.Now()
	for shard := range store.AlarmShards {
		_ = l.Walk(context.Background(), store.CleanupPrefix(shard), func(item store.ObjectMeta) error {
			if k, due, ok := store.ParseCleanup(item.Key); ok && !due.After(now) {
				_ = l.p.cleanActor(context.Background(), k, item.Key, now)
			}
			return nil
		})
	}
}

// storyRegistry is a counter whose every write sets, replaces or cancels the alarm.
func storyRegistry() actor.Registry {
	reg := counterRegistry(1)
	def := reg[testKey.Namespace]
	def.Alarm = func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil }
	add := def.Methods["add"].Handle
	def.Methods["add"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
		res, err := add(ctx, turn, req)
		if err != nil {
			return nil, err
		}
		if n, _ := strconv.Atoi(string(res.Payload)); n%3 == 2 {
			return res, turn.DeleteAlarm(ctx)
		}
		return res, turn.SetAlarm(ctx, time.Now().Add(1000*time.Hour))
	}}
	reg[testKey.Namespace] = def
	return reg
}

// play returns the bucket at the end of a story.
func play(t *testing.T, st story) (b *promisedBucket) {
	const writes = 36
	synctest.Test(t, func(t *testing.T) {
		b = &promisedBucket{Memory: storetest.New(time.Now), t: t, story: st, saves: map[uint64]save{}}
		var closers []func()
		closeAll := func() {
			for _, f := range closers {
				f()
			}
			closers = nil
		}
		defer closeAll()
		move := 0
		open := func() (*line, *actor.Manager) {
			l := &line{promisedBucket: b}
			for try := 0; l.p == nil; try++ {
				p, err := start(t.Context(), l, l, "v1/", 20*time.Second)
				if err != nil && try > 5 {
					t.Fatal(err)
				}
				l.p = p
			}
			l.p.clockError = r2ClockError
			l.p.minCompactObjects, l.p.minCompactBytes, l.p.enableInline = 4, 1, !st.external
			l.p.journalEntries = 6 // so that segments and their deletes meet every failure
			l.p.window = st.windows[move%len(st.windows)]
			// Half the margin ends an upload. That must not be when maintenance looks, every
			// two seconds, or the order would vary.
			l.p.pace = pace{day: 2 * time.Minute, margin: 61 * time.Second}
			l.p.setGCRouter(nobody{})
			l.p.runMaintenance(1)
			if st.noAhead {
				l.p.maintCtx = nil
			}
			m, err := actor.NewManager(storyRegistry(), l.p, actor.Options{
				Dir: t.TempDir(), GroupWindow: -1,
				Eviction: actor.EvictionConfig{Policy: "static"}, // adaptive is slow in virtual time
				Cache:    actor.CacheOptions{IdleEvict: time.Hour},
			})
			if err != nil {
				t.Fatal(err)
			}
			closers = append(closers, m.Close, l.p.Close)
			return l, m
		}
		broken := func() bool {
			b.mu.Lock()
			defer b.mu.Unlock()
			return b.broken != ""
		}
		l, m := open()
		call := func(method, key, want string) {
			for try := 0; !broken(); try++ {
				res, err := m.Invoke(t.Context(), &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: method, IdempotencyKey: key})
				if err == nil || try > 120 {
					b.mu.Lock()
					defer b.mu.Unlock()
					if got := string(res.GetPayload()); err != nil || got != want {
						b.fail("%s %s: got %q, %v, want %s", method, key, got, err, want)
					}
					return
				}
				if l.cut.Load() || !l.p.Live() {
					l, m = open()
				}
				time.Sleep(time.Second)
			}
		}
		call("touch", baselineKey, "0")
		b.told = 1
		remove := func() {
			b.mu.Lock()
			b.deleting = true
			old, _, err := bucketReader(b.Memory, l.p).read(t.Context(), testActor())
			b.mu.Unlock()
			for try := 0; err == nil && !broken(); try++ {
				m.Evict(testKey)
				if err := l.p.DeleteAll(t.Context(), testKey, old.Generation.String()); err == nil {
					break
				} else if try > 120 {
					t.Fatal(err)
				}
				if l.cut.Load() || !l.p.Live() {
					l, m = open()
				}
				time.Sleep(time.Second)
			}
			call("touch", baselineKey, "0")
			b.mu.Lock()
			b.deleting = false
			b.mu.Unlock()
		}
		if st.cleanup > 0 {
			cleaner, _ := open()
			stop, stopped := make(chan struct{}), make(chan struct{})
			defer func() { close(stop); <-stopped }()
			go func() {
				defer close(stopped)
				for {
					select {
					case <-stop:
						return
					case <-time.After(st.cleanup):
						cleaner.clean()
					}
				}
			}()
		}
		arrives, first := 0, 0
		for i := 1; i <= writes && !broken(); i++ {
			call("add", "k"+strconv.Itoa(i), strconv.Itoa(i-first))
			b.mu.Lock()
			b.told = max(b.told, uint64(i-first+1))
			b.mu.Unlock()
			time.Sleep(st.pause)
			switch {
			case i%(17-9*min(1, len(st.windows)-1)) == 0: // 17, or 8 if the setting changes
				m.Close()
				l.p.Close()
				move++
				l, m = open()
			case i%7 == 0:
				m.Evict(testKey)
			case i%11 == 0:
				l.clean()
			}
			if i == st.deletion {
				remove()
				first = i
			}
			b.mu.Lock()
			if b.late != nil {
				arrives = cmp.Or(arrives, i+st.late)
				if i >= arrives {
					b.late()
					b.late = nil
				}
			}
			b.mu.Unlock()
		}
		call("get", "", strconv.Itoa(writes-first))
		call("add", "k"+strconv.Itoa(first+3), "3") // a repeated request
		if st.examine != nil {
			st.examine(b)
			return
		}
		closeAll()
		if broken() {
			return
		}
		// Nobody uses the actor any more. In the end, only its newest version is left.
		l, _ = open()
		for range 60 {
			time.Sleep(time.Minute)
			if l.cut.Load() || !l.p.Live() {
				l, _ = open()
			}
			l.clean()
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.refuseDeletes {
			return
		}
		unused, err := b.unused(l)
		if reminders, _ := b.Memory.List(t.Context(), "meta/cleanup/"); err != nil || len(unused) > 0 || len(reminders) > 0 {
			b.fail("in the end, %d reminders and %v are left, %v", len(reminders), unused, err)
		}
	})
	return b
}

// playAll plays a part of the stories, chosen evenly: 2/16 is the third of 16 parts, which
// together are all of them.
func playAll(t *testing.T, stories []story, part string) {
	var first, step int
	if _, err := fmt.Sscanf(part, "%d/%d", &first, &step); err != nil || step < 1 {
		t.Fatal("EVERY_FAILURE must be like 0/16")
	}
	var played, checks atomic.Int64
	var group sync.WaitGroup
	next := make(chan story)
	for range runtime.GOMAXPROCS(0) {
		group.Go(func() {
			for st := range next {
				t.Run("", func(t *testing.T) {
					b := play(t, st)
					played.Add(1)
					checks.Add(int64(b.checks))
					if b.broken != "" {
						t.Errorf("%s: %s", st, b.broken)
					}
				})
			}
		})
	}
	for i := first; i < len(stories) && !t.Failed(); i += step {
		next <- stories[i]
	}
	close(next)
	group.Wait()
	t.Logf("%d of %d stories, %d states checked", played.Load(), len(stories), checks.Load())
}

// TestEveryFailure plays each story without a failure. With EVERY_FAILURE, it also lets
// each request of each story go wrong in each way.
func TestEveryFailure(t *testing.T) {
	const m, s = time.Minute, time.Second
	var stories []story
	instant, slow := []time.Duration{0}, []time.Duration{12 * s}
	bases := []story{
		{windows: []time.Duration{0}, uploads: instant, pause: 5 * s},
		{windows: []time.Duration{0}, uploads: slow, pause: 5 * s, external: true, noAhead: true},
		// Some uploads take longer than the reminder that was written for them allows.
		{windows: []time.Duration{0}, uploads: []time.Duration{170 * s, 12 * s}, pause: 40 * s, cleanup: 31 * s},
		{windows: []time.Duration{10 * m}, uploads: instant, pause: 5 * s},
		{windows: []time.Duration{10 * m}, uploads: slow, pause: 5 * s, external: true},
		// History ends while the actor is used.
		{windows: []time.Duration{10 * m}, uploads: instant, pause: 130 * s, cleanup: 70 * s},
		// The cleanup runs between the upload of a snapshot and its use.
		{windows: []time.Duration{10 * m}, uploads: instant, pause: 290 * s, cleanup: 31 * s},
		{windows: []time.Duration{10 * m, 3 * m, 0, 7 * m}, uploads: instant, pause: 130 * s, cleanup: 70 * s},
		{windows: []time.Duration{0, 10 * m, 3 * m}, uploads: slow, pause: 130 * s, cleanup: 70 * s, external: true},
		// Deleted when no older reminder is left, and used again before the cleanup.
		{windows: []time.Duration{0, 10 * m}, uploads: slow, pause: 130 * s, cleanup: 31 * s, deletion: 4},
	}
	played := make([]*promisedBucket, len(bases))
	t.Run("without failures", func(t *testing.T) {
		for i, base := range bases {
			t.Run("", func(t *testing.T) {
				t.Parallel()
				played[i] = play(t, base)
				if broken := played[i].broken; broken != "" {
					t.Fatalf("%s: %s", base, broken)
				}
			})
		}
	})
	part := os.Getenv("EVERY_FAILURE")
	if t.Failed() || part == "" {
		return
	}
	for i, base := range bases {
		b := played[i]
		for at := 1; at <= b.changes; at++ {
			key := b.keys[at-1]
			for _, fault := range faults {
				if fault == "leader blocked" && !isLeader(key) || fault == "stored damaged" && !readBack(key) {
					continue
				}
				st := base
				st.at, st.fault = at, fault
				stories = append(stories, st)
				if fault == "arrives late" {
					for _, late := range []int{5, 15} {
						st.late = late
						stories = append(stories, st)
					}
				}
			}
		}
		for at := 1; at <= b.reads; at++ {
			st := base
			st.at, st.fault = -at, "read fails"
			stories = append(stories, st)
		}
	}
	playAll(t, stories, part)
}

// TestDamagedObjects changes, cuts or removes every object in turn. A restore must give
// the right data or an error.
func TestDamagedObjects(t *testing.T) {
	damage := func(t *testing.T, external bool) {
		t.Parallel()
		play(t, story{windows: []time.Duration{10 * time.Minute}, uploads: []time.Duration{0}, pause: 5 * time.Second, external: external, examine: func(b *promisedBucket) {
			b.mu.Lock()
			defer b.mu.Unlock()
			if b.broken != "" {
				t.Fatal(b.broken)
			}
			ctx := t.Context()
			items, _ := b.List(ctx, "")
			restored, refused := 0, 0
			for i, item := range items {
				body, _, _ := b.Memory.Get(ctx, item.Key)
				flipped := append([]byte(nil), body...)
				flipped[i*(len(body)-1)/len(items)] ^= 1 << (i % 8)
				for _, damaged := range [][]byte{nil, body[:len(body)/2], flipped} {
					st := storetest.New(time.Now)
					for _, other := range items {
						object, _, _ := b.Memory.Get(ctx, other.Key)
						if other.Key == item.Key {
							object = damaged
						}
						if object != nil {
							_, _, _ = st.PutIfAbsent(ctx, other.Key, object)
						}
					}
					r, k := bucketReader(st, &Publisher{prefix: "v1/"}), testActor()
					for n, want := range b.saves {
						if (int(n)+i)%16 != 0 {
							continue
						}
						m, err := r.boundary(ctx, k, Point{TXID: ltx.TXID(n)}, time.Now())
						if err == nil {
							err = restoreTo(b.t.TempDir(), r, k, m)
						}
						switch {
						case errors.Is(err, errWrongData) || err == nil && m.Latest.Head.Pos != want.head.Pos:
							t.Fatalf("wrong data for save %d from a damaged %s", n, item.Key)
						case err != nil:
							refused++
						default:
							restored++
						}
					}
				}
			}
			if restored == 0 || refused == 0 {
				t.Fatalf("restored %d, refused %d", restored, refused)
			}
		}})
	}
	t.Run("small files", func(t *testing.T) { damage(t, false) })
	t.Run("one file for each save", func(t *testing.T) { damage(t, true) })
}
