// Package durable publishes SQLite actor batches to Cloudflare R2.
package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/r2"
)

// Config selects the R2 bucket, credentials, lease, retention and peer settings.
type Config struct {
	Endpoint, Bucket, Prefix     string // Prefix includes the layout version and trailing slash.
	AccessKeyID, SecretAccessKey string
	LeaseTTL                     time.Duration
	CompactionRatio              float64
	EnablePITR                   bool // opt in only after all readers support the new format
	Peer                         Peer
}

// Publisher owns actor claims, publications, recovery, compaction and retention.
type Publisher struct {
	data              store.Store
	prefix            string
	lease             lease
	active            sync.Map // one local activation per actor, including during restore
	restores, uploads chan struct{}
	releases          chan struct{}
	ratio             float64
	maintenance       context.CancelFunc
	workers           sync.WaitGroup
	budget            stagingBudget
	legacyWrites      bool
	clockError        time.Duration
	retiredHints      chan string
}

// Open runs the conditional-write probe and registers a fresh boot identity
// before returning. Stop serving on Done; drain the manager before Close.
func Open(ctx context.Context, cfg Config) (*Publisher, error) {
	if cfg.CompactionRatio == 0 {
		cfg.CompactionRatio = 1
	}
	if !(cfg.CompactionRatio >= 1 && cfg.CompactionRatio <= 4) {
		return nil, errors.New("compaction ratio must be in [1, 4]")
	}
	client := func() (*r2.Client, error) {
		return r2.New(cfg.Endpoint, cfg.Bucket, cfg.Prefix, cfg.AccessKeyID, cfg.SecretAccessKey)
	}
	data, err := client()
	if err != nil {
		return nil, err
	}
	// Lease I/O must not queue behind LTX traffic on the same transport.
	control, err := client()
	if err != nil {
		return nil, err
	}
	p, err := startPeer(ctx, data, control, cfg.Prefix, cfg.LeaseTTL, cfg.Peer)
	if err != nil {
		return nil, err
	}
	p.legacyWrites = !cfg.EnablePITR
	p.clockError = r2ClockError
	p.runMaintenance(cfg.CompactionRatio)
	return p, nil
}

func start(ctx context.Context, data, control store.Store, prefix string, ttl time.Duration) (*Publisher, error) {
	return startPeer(ctx, data, control, prefix, ttl, Peer{})
}

func startPeer(ctx context.Context, data, control store.Store, prefix string, ttl time.Duration, peer Peer) (*Publisher, error) {
	if ttl < 15*time.Second || ttl > 60*time.Second {
		return nil, errors.New("lease TTL must be 15–60s")
	}
	if _, err := store.NewActorKey(prefix, "x", "x"); err != nil {
		return nil, err
	}
	p := &Publisher{
		retiredHints: make(chan string, 256),
		data:         data, prefix: prefix, lease: lease{store: control, ttl: ttl, self: peer},
		restores: make(chan struct{}, 4), uploads: make(chan struct{}, 16), releases: make(chan struct{}, 256),
	}
	if err := p.lease.start(ctx); err != nil {
		return nil, err
	}
	return p, nil
}

// Done closes when this boot loses its lease or shuts down.
func (p *Publisher) Done() <-chan struct{} { return p.lease.done }

// Live checks the deadline too, even if the renewal goroutine was paused.
func (p *Publisher) Live() bool { return p.lease.live() }

// Close stops maintenance and renewals and waits for the boot to become done.
func (p *Publisher) Close() {
	if p.maintenance != nil {
		p.maintenance()
		p.workers.Wait()
	}
	p.lease.cancel()
	<-p.Done()
}

type manifest struct {
	Transition store.ID  `json:"transition_id"`
	Generation store.ID  `json:"generation"`
	Owner      store.ID  `json:"owner"`
	Epoch      uint64    `json:"epoch"`
	Deleted    bool      `json:"deleted"`
	Snapshot   reference `json:"snapshot"`
	Latest     reference `json:"latest"`
}

func putJSON(ctx context.Context, st store.Store, key string, value any, version string) (string, error) {
	body, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	v, ok, err := store.PutIfSettled(ctx, st, key, body, version)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", ErrFenced
	}
	return v, nil
}

// A rejected retry does not settle an earlier ambiguous request.
func classify(err error) error {
	if errors.Is(err, store.ErrThrottled) && !errors.Is(err, store.ErrOutcomeUnknown) {
		return errors.Join(actor.ErrOverloaded, err)
	}
	return err
}

func (p *Publisher) read(ctx context.Context, k store.ActorKey) (manifest, string, error) {
	body, v, err := p.data.Get(ctx, k.Leader())
	if err != nil {
		return manifest{}, "", err
	}
	var m manifest
	if err := json.Unmarshal(body, &m); err != nil {
		return manifest{}, "", err
	}
	// v1 uses canonical encoding. Don't silently zero a missing field or
	// overwrite a record from a newer protocol with fields we don't know.
	canonical, err := json.Marshal(m)
	if err != nil || !bytes.Equal(body, canonical) || v == "" || !m.valid() {
		return manifest{}, "", errors.New("invalid actor manifest")
	}
	if key := m.Latest.Head.Alarm; key != "" {
		h, ok := store.ParseHint(key)
		if !ok || h.Actor != k || h.Generation != m.Generation {
			return manifest{}, "", errors.New("invalid alarm reference")
		}
	}
	return m, v, nil
}

func (p *Publisher) transition(ctx context.Context, key store.ActorKey, m *manifest, v string) (string, error) {
	if !p.lease.live() {
		return "", ErrFenced
	}
	m.Transition = store.NewID()
	if !m.valid() {
		return "", errors.New("invalid manifest transition")
	}
	return putJSON(ctx, p.data, key.Leader(), m, v)
}

// Acquire claims an actor and restores its committed database to path.
func (p *Publisher) Acquire(ctx context.Context, key actor.Key, path string, maxSchema uint32) (actor.Session, actor.Head, error) {
	return p.acquire(ctx, key, path, maxSchema, "")
}

// AcquireAlarm claims an actor for the alarm identified by hint.
func (p *Publisher) AcquireAlarm(ctx context.Context, key actor.Key, path string, maxSchema uint32, hint string) (actor.Session, actor.Head, error) {
	if hint == "" {
		return nil, actor.Head{}, actor.ErrInvalid
	}
	return p.acquire(ctx, key, path, maxSchema, hint)
}

func (p *Publisher) acquire(ctx context.Context, key actor.Key, path string, maxSchema uint32, hint string) (actor.Session, actor.Head, error) {
	k, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return nil, actor.Head{}, err
	}
	if _, busy := p.active.LoadOrStore(k, true); busy {
		return nil, actor.Head{}, ErrOwned
	}
	s, err := p.claim(ctx, k, maxSchema, hint)
	if s == nil {
		p.active.Delete(k)
		if errors.Is(err, ErrOwned) || errors.Is(err, ErrFenced) {
			err = errors.Join(actor.ErrMoved, err)
		}
		return nil, actor.Head{}, classify(err)
	}
	head := s.m.Latest.Head
	if err == nil && !head.Pos.IsZero() {
		err = s.restore(ctx, path)
	}
	if err == nil && p.CachesImage() {
		err = s.cache(ctx, path)
	}
	// Strong reads need the verified head and ownership guard only.
	// Repair time receipts before advancing the head or snapshot instead.
	if err == nil {
		err = s.Validate(ctx, head)
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
		defer cancel()
		s.Close(cleanup)
		return nil, actor.Head{}, classify(err)
	}
	p.active.Store(k, s)
	return s, head, nil
}

func (p *Publisher) claim(ctx context.Context, k store.ActorKey, maxSchema uint32, hint string) (*session, error) {
	m, v, err := p.read(ctx, k)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, err
	}
	// Unlike an ordinary call, a delayed wake must never recreate a
	// tombstoned actor or claim an unrelated schedule.
	if hint != "" && (m.Deleted || m.Latest.Head.Alarm != hint) {
		return nil, ErrFenced
	}
	prior := m
	if m.Deleted || err != nil {
		m = manifest{Generation: store.NewID(), Epoch: m.Epoch}
	}
	if m.Latest.Head.Schema > maxSchema {
		return nil, errors.New("committed schema exceeds supported version")
	}
	if err := p.lease.eligible(ctx, m.Owner); err != nil {
		return nil, err
	}
	m.Owner = p.lease.node
	m.Epoch++
	next, err := p.transition(ctx, k, &m, v)
	if errors.Is(err, store.ErrOutcomeUnknown) {
		// Fence a delayed claim on its original guard. Keep any previous
		// history (including a tombstone), or reserve the empty generation.
		if v == "" {
			prior = m
		}
		prior.Epoch = m.Epoch
		return &session{p: p, key: k, m: prior, version: v, attempted: &m}, err
	}
	if err != nil {
		return nil, err
	}
	return &session{p: p, key: k, m: m, version: next, maxSchema: maxSchema, tracker: new(ltxlog.Tracker)}, nil
}

// The publication lane and snapshot installation share the same CAS guard.
type session struct {
	mu                      sync.Mutex
	p                       *Publisher
	key                     store.ActorKey
	m                       manifest
	version                 string
	maxSchema               uint32
	tracker                 *ltxlog.Tracker
	attempted               *manifest // exact bytes of an unresolved claim or publication
	closed                  bool
	image                   *os.File
	snapshotBytes, logBytes int64
	compacting              chan struct{}
	prepared                *reference // unpublished bridge from legacy history
	confirmed               int64
}

func (s *session) Epoch() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m.Epoch
}

func (s *session) AlarmGeneration() store.ID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m.Generation
}

// Owner reads the current route, never a LIST result. A cold route still
// needs Acquire to recheck eligibility and CAS the exact manifest.
func (p *Publisher) Owner(ctx context.Context, key actor.Key) (store.ID, uint64, uint32, error) {
	k, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return store.ID{}, 0, 0, actor.ErrInvalid
	}
	m, _, err := p.read(ctx, k)
	if errors.Is(err, store.ErrNotFound) || m.Deleted {
		return store.ID{}, 0, 0, nil
	}
	return m.Owner, m.Epoch, m.Latest.Head.Schema, classify(err)
}

// Observe reads a peer heartbeat and reports whether it is currently live.
func (p *Publisher) Observe(ctx context.Context, id store.ID) (Peer, bool, error) {
	peer, err := p.lease.observe(ctx, id)
	if errors.Is(err, ErrOwned) {
		return peer, false, nil
	}
	return peer, err == nil, classify(err)
}

func (s *session) Validate(ctx context.Context, expected actor.Head) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.tracker == nil || expected != s.m.Latest.Head || !s.p.lease.live() {
		return ErrFenced
	}
	m, v, err := s.p.read(ctx, s.key)
	if err != nil {
		return classify(err)
	}
	if m != s.m || v != s.version || !s.p.lease.live() {
		return ErrFenced
	}
	return ctx.Err()
}

const releaseTimeout = 5 * time.Second

func (s *session) Close(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.image != nil {
		s.image.Close()
	}
	s.tracker = nil
	defer s.p.active.Delete(s.key)
	err := s.release(ctx)
	if err != nil && !errors.Is(err, ErrFenced) {
		// A data-plane outage can outlive Close while the independent lease
		// continues renewing. Bound retries and retained cleanup records.
		select {
		case s.p.releases <- struct{}{}:
			go s.retryRelease()
		default:
			s.p.lease.cancel() // let peers recover rather than strand ownership
		}
	}
	return err
}

func (s *session) retryRelease() {
	defer func() { <-s.p.releases }()
	for delay := time.Second; ; delay = min(2*delay, 10*time.Second) {
		select {
		case <-s.p.Done():
			return
		case <-time.After(delay):
		}
		ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
		err := s.release(ctx)
		cancel()
		if err == nil || errors.Is(err, ErrFenced) {
			return
		}
	}
}

func (s *session) release(ctx context.Context) error {
	// Compete with any in-flight claim or commit on its original guard.
	// A fresh ownerless PUT consumes even an absent or already released guard.
	m := s.m
	m.Owner = store.ID{}
	_, err := s.p.transition(ctx, s.key, &m, s.version)
	if !errors.Is(err, ErrFenced) || s.attempted == nil {
		return err
	}
	// Never adopt an arbitrary newer guard, even for the same boot. Only
	// release the exact transition we sent, preserving its committed head.
	m, v, err := s.p.read(ctx, s.key)
	if err != nil {
		return err
	}
	if m != *s.attempted {
		return ErrFenced
	}
	m.Owner = store.ID{}
	_, err = s.p.transition(ctx, s.key, &m, v)
	return err
}

// Generation supplies a deletion token. Keep it across retries; obtaining a
// fresh token could target an actor recreated after an ambiguous response.
func (p *Publisher) Generation(ctx context.Context, key actor.Key) (string, error) {
	k, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return "", err
	}
	m, _, err := p.read(ctx, k)
	if err != nil {
		return "", err
	}
	return m.Generation.String(), nil
}

// DeleteAll tombstones exactly one generation. Evict a resident incarnation
// before deletion to avoid a racing request failing its publication gate.
func (p *Publisher) DeleteAll(ctx context.Context, key actor.Key, generation string) error {
	k, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return err
	}
	m, v, err := p.read(ctx, k)
	if err != nil {
		return err
	}
	if generation != m.Generation.String() {
		return ErrFenced
	}
	if m.Deleted {
		return nil
	}
	if err := p.lease.eligible(ctx, m.Owner); err != nil {
		return err
	}
	m.Owner, m.Deleted = store.ID{}, true
	m.Epoch++
	_, err = p.transition(ctx, k, &m, v)
	if err == nil {
		p.retireHint(m.Latest.Head.Alarm)
	}
	return err
}
