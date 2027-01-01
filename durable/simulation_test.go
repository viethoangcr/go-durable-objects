package durable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/cryptotest"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
	"github.com/viethoangcr/go-durable-objects/internal/testutil/linearizability"
)

// Randomness drives the single-threaded event schedule and data PUTs only.
// Boot and transition nonces are opaque: neither ordering nor decisions
// depend on them. Heartbeats have separate, scheduled pause faults.
type faultStore struct {
	store.Store
	mu      sync.Mutex
	random  *rand.Rand
	enabled bool
	counts  [3]int
}

func (s *faultStore) inject(enabled bool) {
	s.mu.Lock()
	s.enabled = enabled
	s.mu.Unlock()
}

func (s *faultStore) put(send func() (string, bool, error)) (string, bool, error) {
	s.mu.Lock()
	enabled := s.enabled
	var n int
	if enabled {
		n = s.random.IntN(100)
		if n < 8 {
			s.counts[0]++
			s.mu.Unlock()
			return "", false, errors.New("503 before apply")
		}
	}
	s.mu.Unlock()
	if !enabled {
		return send()
	}
	v, ok, err := send()
	if !ok || n >= 16 {
		return v, ok, err
	}
	if n < 12 {
		s.mu.Lock()
		s.counts[1]++
		s.mu.Unlock()
		// A transparent repeat after a lost success encounters a 412 on the
		// original guard. Neither response alone proves the write committed.
		if _, applied, repeatErr := send(); applied || repeatErr != nil {
			panic("conditional retry after lost success did not conflict")
		}
		return "", false, errors.Join(store.ErrOutcomeUnknown, context.DeadlineExceeded)
	}
	s.mu.Lock()
	s.counts[2]++
	s.mu.Unlock()
	return "", false, errors.Join(store.ErrOutcomeUnknown, errors.New("503 after apply"))
}

func (s *faultStore) PutIfAbsent(ctx context.Context, k string, b []byte) (string, bool, error) {
	return s.put(func() (string, bool, error) { return s.Store.PutIfAbsent(ctx, k, b) })
}

func (s *faultStore) PutIfMatch(ctx context.Context, k string, b []byte, v string) (string, bool, error) {
	// Leave cleanup deterministic so a background release never consumes
	// an event intended for the simulated foreground client.
	if strings.HasSuffix(k, "leader.json") && bytes.Contains(b, []byte(`"owner":"00000000000000000000000000000000"`)) {
		return s.Store.PutIfMatch(ctx, k, b, v)
	}
	return s.put(func() (string, bool, error) { return s.Store.PutIfMatch(ctx, k, b, v) })
}

type replica struct {
	pub     *Publisher
	control *stalled
}

type room struct {
	key     actor.Key
	path    string
	owner   *session
	db      *sqlite.DB
	head    actor.Head
	ack     actor.Head
	epoch   uint64
	history string
	entries int64 // in the owner's copy, including unacknowledged writes
}

type SimulationRoom struct {
	Key     actor.Key
	History string
	Epoch   uint64
}

// Entries counts the mutations in a ledger: numbered writes from Simulate, then
// one word per recovery increment or alarm. Clients see it as a counter.
func Entries(ledger string) int64 {
	return int64(strings.Count(ledger, ",") + strings.Count(ledger, "healed") + strings.Count(ledger, "awake"))
}

// Simulate passes the surviving store, via fresh publishers, to the external
// package test so recovery can use the real router without an import cycle.
// The last arguments of recoverRooms switch data PUT faults and pause the lease
// renewals of one publisher until the returned function runs.
func Simulate(t *testing.T, seed uint64, attempts *linearizability.Recorder, recoverRooms func([]*Publisher, []SimulationRoom, func(bool), func(int) func())) {
	random := rand.New(rand.NewPCG(seed, 99))
	ctx := t.Context()
	dir := t.TempDir()
	var skew atomic.Int64
	mem := storetest.New(func() time.Time { return time.Now().Add(time.Duration(skew.Load())) })
	data := &faultStore{Store: mem, random: rand.New(rand.NewPCG(seed, 101)), enabled: true}
	var pods [3]replica
	boot := func(i int, schema uint32) {
		control := &stalled{Store: mem, renew: make(chan struct{})}
		cfg := testConfig(15*time.Second, Peer{Address: fmt.Sprintf("pod-%d:7000", i), MaxSchema: schema})
		cfg.Format.IdleConfirmDelay = 2 * time.Second
		p, err := startPeer(ctx, data, control, "v1/", cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		pods[i] = replica{p, control}
	}
	boot(0, 2)
	boot(1, 1)
	boot(2, 1)
	rooms := make([]room, 8)
	for i := range rooms {
		id := fmt.Sprintf("room-%d", i)
		rooms[i] = room{key: actor.Key{Namespace: "sim", ID: id}, path: filepath.Join(dir, id)}
	}
	defer func() {
		for _, r := range rooms {
			if r.db != nil {
				r.db.Discard()
			}
		}
		for _, p := range pods {
			p.pub.Close()
		}
	}()
	step := 0
	takeovers, writes, inlineWrites, refused, stale := 0, 0, 0, 0, 0
	closeRoom := func(r *room, release bool) {
		if r.db == nil {
			return
		}
		r.db.Discard()
		if release {
			r.owner.Close(ctx)
		}
		r.db = nil
		r.owner = nil
	}
	acquire := func(r *room, p *Publisher) bool {
		path := r.path + fmt.Sprint("-", step)
		schema := p.Self().MaxSchema
		s, head, err := p.Acquire(ctx, r.key, path, schema)
		if err != nil {
			if schema < r.ack.Schema {
				refused++
			}
			return false
		}
		current := s.(*session)
		if head.Schema > schema || head.Schema < r.ack.Schema || head.Pos.TXID < r.ack.Pos.TXID ||
			(head.Pos.TXID == r.ack.Pos.TXID && head != r.ack) || current.Epoch() <= r.epoch {
			t.Fatalf("step %d: regressed epoch/schema/head: %d %+v after %d %+v", step, current.Epoch(), head, r.epoch, r.ack)
		}
		if r.owner != nil {
			if r.owner.p.Live() || r.owner.Validate(ctx, r.head) == nil || r.owner.ValidateLocal(r.head) == nil {
				t.Fatal("live owner displaced or stale read")
			}
			// Deliver a delayed manifest PUT on the former owner's real
			// guard independently of whether the paused process self-fenced.
			old := r.owner
			m := old.m
			m.Transition = store.NewID()
			if _, err := putManifest(ctx, mem, old.key.Leader(), m, old.version); !errors.Is(err, ErrFenced) {
				t.Fatal("late CAS committed", err)
			}
			stale++
			closeRoom(r, false)
		}
		if !head.Pos.IsZero() {
			tracker, err := ltxlog.Open(path, head.Pos)
			if err != nil || tracker.Pos() != head.Pos {
				t.Fatal("restored SQLite checksum", err)
			}
			takeovers++
		}
		db, err := sqlite.Open(ctx, path, head.Pos)
		if err != nil {
			t.Fatal(err)
		}
		r.db, r.owner, r.head, r.epoch = db, current, head, current.Epoch()
		if !head.Pos.IsZero() {
			var history string
			var actual uint32
			returned := attempts.Call(p.Self().Address, r.key.ID, "")
			_, err = db.Turn(ctx, io.Discard, func(tx sqlite.Tx) error {
				if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&actual); err != nil {
					return err
				}
				return tx.QueryRowContext(ctx, "SELECT value FROM ledger").Scan(&history)
			})
			if err != nil || actual != head.Schema || !strings.HasPrefix(history, r.history) {
				t.Fatalf("step %d: restored %q after %q: %v", step, history, r.history, err)
			}
			r.entries = Entries(history)
			returned(r.entries, linearizability.OK)
		} else {
			r.entries = 0
		}
		return true
	}
	write := func(r *room) bool {
		var buf bytes.Buffer
		var history string
		schema := r.owner.maxSchema
		ms := time.Now().UnixMilli()
		hint := r.owner.key.Hint(uint64(ms), r.owner.m.Generation, store.NewID())
		returned := attempts.Call(r.owner.p.Self().Address, r.key.ID, fmt.Sprint(step))
		pos, err := r.db.Turn(ctx, &buf, func(tx sqlite.Tx) error {
			if r.head.Pos.IsZero() {
				if _, err := tx.ExecContext(ctx, `CREATE TABLE ledger(value TEXT); INSERT INTO ledger VALUES('');
					CREATE TABLE _do_meta(id INTEGER PRIMARY KEY,alarm_at_ms INTEGER,retry_count INTEGER,indexed_hint_key TEXT);
					CREATE TABLE _do_requests(key TEXT PRIMARY KEY, fingerprint BLOB NOT NULL, result BLOB NOT NULL) WITHOUT ROWID`); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO _do_meta VALUES(1,?,0,?)", ms, hint); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", schema)); err != nil {
				return err
			}
			return tx.QueryRowContext(ctx, "UPDATE ledger SET value=value||? RETURNING value", fmt.Sprintf("%d,", step)).Scan(&history)
		})
		if err != nil {
			t.Fatal(err)
		}
		next := actor.Head{Schema: schema, Pos: pos, Alarm: hint}
		if err := r.owner.Publish(ctx, r.head, next, buf.Bytes()); err != nil {
			closeRoom(r, true)
			return false
		}
		m, _, err := r.owner.p.read(ctx, r.owner.key)
		if err != nil || m.Epoch != r.epoch || NodeID(m.Owner) != r.owner.p.Self().Node || m.Latest.Head != next ||
			next.Schema < r.ack.Schema || !strings.HasPrefix(history, r.history) {
			t.Fatalf("step %d: invalid acknowledgment, epoch %d manifest %+v", step, r.epoch, m)
		}
		if len(m.Journal) > 0 && m.Journal[len(m.Journal)-1].Inline {
			inlineWrites++
		}
		r.ack, r.head, r.history, r.entries = next, next, history, Entries(history)
		returned(r.entries, linearizability.OK)
		writes++
		return true
	}
	for ; step < 1000; step++ {
		r := &rooms[random.IntN(len(rooms))]
		p := pods[random.IntN(len(pods))].pub
		switch random.IntN(100) {
		case 0, 1:
			// A restart reuses the address but not the process identity.
			pods[2].pub.Close()
			boot(2, 1+random.Uint32N(2))
		case 2:
			victim := pods[2]
			victim.control.block.Store(true)
			time.Sleep(time.Until(victim.pub.LeaseDeadline()) - 500*time.Millisecond)
			synctest.Wait()
			if victim.pub.Ready() || !victim.pub.Live() {
				t.Fatal("soft fence")
			}
			time.Sleep(time.Second)
			synctest.Wait()
			if victim.pub.Live() {
				t.Fatal("hard fence")
			}
			close(victim.control.renew)
			synctest.Wait()
			if victim.pub.Live() {
				t.Fatal("late renewal revived an expired boot")
			}
			victim.pub.Close()
			boot(2, 1+random.Uint32N(2))
		case 3, 4, 5:
			skew.Store(int64(time.Duration(random.IntN(97)-48) * time.Hour))
			if _, err := p.discover(ctx, nil); err != nil {
				t.Fatal(err)
			}
		case 6, 7, 8, 9, 10:
			if r.owner != nil && r.owner.p.Live() {
				closeRoom(r, true)
			}
		default:
			if r.owner == nil || r.owner.p != p {
				acquire(r, p)
			} else if random.IntN(3) == 0 {
				write(r)
			} else {
				returned := attempts.Call(p.Self().Address, r.key.ID, "")
				var err error
				if step%2 == 0 {
					err = r.owner.ValidateLocal(r.head)
				} else {
					err = r.owner.Validate(ctx, r.head)
				}
				if err != nil {
					t.Fatal("owner read", err)
				}
				returned(r.entries, linearizability.OK)
			}
		}
		time.Sleep(time.Duration(random.IntN(500)) * time.Millisecond)
		synctest.Wait()
	}
	data.inject(false)
	if writes == 0 || inlineWrites == 0 || takeovers == 0 || refused == 0 || stale == 0 || data.counts[0]*data.counts[1]*data.counts[2] == 0 {
		t.Fatalf("insufficient fault coverage: writes %d inline %d restores %d schema refusals %d stale %d faults %v", writes, inlineWrites, takeovers, refused, stale, data.counts)
	}
	// Simultaneous process loss. No releases or pre-observation: route
	// resolution itself must establish takeover eligibility after restart.
	var expected []SimulationRoom
	for _, r := range rooms {
		if r.ack.Alarm == "" {
			t.Fatal("no committed schedule", r.key)
		}
		// Nothing restores a hint, so every saved alarm must have one.
		if _, _, err := mem.Get(ctx, r.ack.Alarm); err != nil {
			t.Fatal("committed schedule without a hint", r.key, err)
		}
		expected = append(expected, SimulationRoom{r.key, r.history, r.epoch})
	}
	for _, pod := range pods {
		pod.pub.Close()
	}
	time.Sleep(16 * time.Second)
	// Seed the replacement identities that drive rendezvous. Skew hides
	// them from the first LIST until renewals and discovery converge.
	cryptotest.SetGlobalRandom(t, seed)
	skew.Store(int64(-48 * time.Hour))
	boot(0, 1)
	boot(1, 2)
	boot(2, 2)
	skew.Store(0)
	pause := func(i int) func() {
		control := pods[i].control
		control.block.Store(true)
		return func() { close(control.renew) }
	}
	recoverRooms([]*Publisher{pods[0].pub, pods[1].pub, pods[2].pub}, expected, data.inject, pause)
}

// SimulationHead returns the last committed head of an actor.
func SimulationHead(ctx context.Context, p *Publisher, key actor.Key) (actor.Head, error) {
	k, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return actor.Head{}, err
	}
	m, _, err := p.read(ctx, k)
	return m.Latest.Head, err
}

// WithDefaults exposes the effective configuration to external tests.
func (c Config) WithDefaults() Config {
	c.defaults()
	return c
}
