// Package durable publishes SQLite actor batches to object storage: Cloudflare
// R2, Amazon S3 or Azure Blob.
package durable

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// CompactionConfig tunes background LTX compaction thresholds and CAS sharing.
type CompactionConfig struct {
	Ratio      float64
	MinBytes   int64
	MinObjects int
	ShareCAS   bool
}

// FormatConfig controls the durable manifest format and write-path rollout. The
// zero value writes the v2 journal with inline deltas, like the godo server.
// These flags affect writes only; every format stays readable.
type FormatConfig struct {
	EnablePITR bool // opt in only after all readers support the new format
	// DisableJournal writes the legacy v1 format instead of the v2 binary-framed
	// manifest and .seg seals. Set it while older binaries that cannot read v2
	// share the prefix. Existing actors keep their format either way, but with
	// the journal enabled, v1 actors gain PITR history on their next write.
	DisableJournal bool
	// DisableInline stores small LTX deltas as separate objects instead of in
	// the v2 manifest. It has no effect with DisableJournal.
	DisableInline bool
	// IdleConfirmDelay delays confirming an idle v2 journal boundary (default 2s).
	IdleConfirmDelay time.Duration
}

// AlarmConfig configures distributed alarm sharding and repair intervals.
type AlarmConfig struct {
	Shards         int // 1..16 (default 16)
	RepairInterval time.Duration
}

// ConcurrencyConfig bounds simultaneous object-store uploads and restores.
type ConcurrencyConfig struct {
	// MaxUploads bounds concurrent publications (0 defaults to 16, range 1..512).
	MaxUploads int
	// MaxRestores bounds concurrent restores (0 defaults to 4, range 1..256).
	MaxRestores int
}

// Config selects the object-store backend, lease/peer identity, and subsystem
// tuning for a durable Publisher.
type Config struct {
	Store      StoreConfig
	Peer       Peer
	LeaseTTL   time.Duration // 15–60s (default 20s)
	Compaction CompactionConfig
	Format     FormatConfig
	Alarms     AlarmConfig
	Limits     ConcurrencyConfig
	// Observability selects the logger, metrics registerer and tracing used by
	// the publisher. The zero value uses the process-wide defaults.
	Observability actor.ObservabilityOptions
}

// Publisher owns actor claims, publications, recovery, compaction and retention.
type Publisher struct {
	data                store.Store
	tel                 *telemetry.Telemetry
	prefix              string
	lease               lease
	active              sync.Map // one local activation per actor, including during restore
	restores, uploads   chan struct{}
	releases            chan struct{}
	ratio               float64
	minCompactBytes     int64
	minCompactObjects   int
	shareCompactionCAS  bool
	maintenance         context.CancelFunc
	workers             sync.WaitGroup
	budget              stagingBudget
	legacyWrites        bool
	enableJournal       bool
	enableInline        bool
	alarmShards         int
	alarmRepairInterval time.Duration
	idleConfirmDelay    time.Duration
	clockError          time.Duration
	retiredHints        chan string
	gcOwner             atomic.Pointer[func() bool]
	alarmNamespaces     atomic.Pointer[map[string]bool]
}

func (c *Config) defaults() {
	if c.LeaseTTL == 0 {
		c.LeaseTTL = 20 * time.Second
	}
	if c.Compaction.Ratio == 0 {
		c.Compaction.Ratio = 1
	}
	if c.Alarms.Shards == 0 {
		c.Alarms.Shards = 16
	}
	if c.Alarms.RepairInterval == 0 {
		c.Alarms.RepairInterval = time.Minute
	}
	if c.Format.IdleConfirmDelay == 0 && !c.Format.DisableJournal {
		c.Format.IdleConfirmDelay = 2 * time.Second
	}
}

var errStoreRequired = errors.New("durable storage config is required")

// IsZero reports whether c has no storage backend or durable tuning configured.
func (c Config) IsZero() bool {
	return c.Store == nil && c.Peer.IsZero() && c.LeaseTTL == 0 &&
		c.Compaction == (CompactionConfig{}) && c.Format == (FormatConfig{}) &&
		c.Alarms == (AlarmConfig{}) && c.Limits == (ConcurrencyConfig{})
}

// Validate checks tuning limits after applying defaults, without opening
// storage or checking credentials.
func (c Config) Validate() error {
	c.defaults()
	if c.Store != nil {
		if missingStore(c.Store) {
			return errStoreRequired
		}
		if err := c.Store.validateStore(); err != nil {
			return err
		}
	}
	if err := validateLeaseTTL(c.LeaseTTL); err != nil {
		return err
	}
	if !(c.Compaction.Ratio >= 1 && c.Compaction.Ratio <= 4) {
		return errors.New("compaction ratio must be in [1, 4]")
	}
	if c.Alarms.Shards < 1 || c.Alarms.Shards > 16 {
		return errors.New("alarm shards must be in [1, 16]")
	}
	if c.Limits.MaxUploads < 0 || c.Limits.MaxUploads > 512 {
		return errors.New("max concurrent uploads must be in [1, 512]")
	}
	if c.Limits.MaxRestores < 0 || c.Limits.MaxRestores > 256 {
		return errors.New("max concurrent restores must be in [1, 256]")
	}
	return nil
}

func validateLeaseTTL(ttl time.Duration) error {
	if ttl < 15*time.Second || ttl > 60*time.Second {
		return errors.New("lease TTL must be 15–60s")
	}
	return nil
}

// Open runs the conditional-write probe and registers a fresh boot identity
// before returning. Stop serving on Done; drain the manager before Close.
func Open(ctx context.Context, cfg Config) (*Publisher, error) {
	cfg.defaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Store == nil {
		return nil, errStoreRequired
	}
	tel, err := telemetry.New(telemetry.Options(cfg.Observability))
	if err != nil {
		return nil, err
	}
	data, err := cfg.Store.openStore()
	if err != nil {
		return nil, err
	}
	// Lease I/O must not queue behind LTX traffic on the same transport.
	control, err := cfg.Store.openStore()
	if err != nil {
		return nil, err
	}
	data.SetTelemetry(tel)
	control.SetTelemetry(tel)
	p, err := startPeer(ctx, data, control, cfg.Store.storePrefix(), cfg.LeaseTTL, cfg.Peer, tel)
	if err != nil {
		return nil, err
	}
	p.legacyWrites = !cfg.Format.EnablePITR && cfg.Format.DisableJournal
	p.enableJournal = !cfg.Format.DisableJournal
	p.enableInline = p.enableJournal && !cfg.Format.DisableInline
	p.alarmShards = cfg.Alarms.Shards
	p.alarmRepairInterval = cfg.Alarms.RepairInterval
	p.idleConfirmDelay = cfg.Format.IdleConfirmDelay
	if cfg.Limits.MaxUploads > 0 {
		p.uploads = make(chan struct{}, cfg.Limits.MaxUploads)
	}
	if cfg.Limits.MaxRestores > 0 {
		p.restores = make(chan struct{}, cfg.Limits.MaxRestores)
	}
	p.minCompactBytes = cfg.Compaction.MinBytes
	if p.minCompactBytes == 0 {
		if p.enableJournal {
			p.minCompactBytes = 1 << 20
		} else {
			p.minCompactBytes = 128 << 10
		}
	}
	p.minCompactObjects = cfg.Compaction.MinObjects
	if p.minCompactObjects == 0 && p.enableJournal {
		p.minCompactObjects = 32
	}
	p.shareCompactionCAS = cfg.Compaction.ShareCAS || p.enableJournal
	p.clockError = r2ClockError
	p.runMaintenance(cfg.Compaction.Ratio)
	return p, nil
}

func start(ctx context.Context, data, control store.Store, prefix string, ttl time.Duration) (*Publisher, error) {
	return startPeer(ctx, data, control, prefix, ttl, Peer{}, nil)
}

func startPeer(ctx context.Context, data, control store.Store, prefix string, ttl time.Duration, peer Peer, tel *telemetry.Telemetry) (*Publisher, error) {
	if err := validateLeaseTTL(ttl); err != nil {
		return nil, err
	}
	if _, err := store.NewActorKey(prefix, "x", "x"); err != nil {
		return nil, err
	}
	tel = cmp.Or(tel, telemetry.Detached())
	p := &Publisher{
		retiredHints:        make(chan string, 256),
		data:                data,
		tel:                 tel,
		prefix:              prefix,
		lease:               lease{store: control, ttl: ttl, self: peer, tel: tel},
		restores:            make(chan struct{}, 4),
		uploads:             make(chan struct{}, 16),
		releases:            make(chan struct{}, 256),
		alarmShards:         16,
		alarmRepairInterval: time.Minute,
		minCompactBytes:     128 << 10,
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
	Format     int            `json:"format,omitempty"` // 0 = legacy v1 JSON, 2 = binary-framed journal
	Transition store.ID       `json:"transition_id"`
	Generation store.ID       `json:"generation"`
	Owner      store.ID       `json:"owner"`
	Epoch      uint64         `json:"epoch"`
	Deleted    bool           `json:"deleted"`
	Snapshot   reference      `json:"snapshot"`
	Latest     reference      `json:"latest"`
	PrevSeg    *segRef        `json:"prev_seg,omitempty"`
	Journal    []journalEntry `json:"journal,omitempty"`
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

func putManifest(ctx context.Context, st store.Store, key string, m manifest, version string) (string, error) {
	// Even a successful settlement can leave an earlier transport attempt
	// reading the request body. Give each operation its own immutable bytes.
	body, err := encodeManifest(m)
	if err != nil {
		return "", err
	}
	return putRawManifest(ctx, st, key, body, version)
}

func putRawManifest(ctx context.Context, st store.Store, key string, body []byte, version string) (string, error) {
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
	m, err := decodeManifest(body)
	if err != nil || v == "" {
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
	return putManifest(ctx, p.data, key.Leader(), *m, v)
}

func (p *Publisher) transitionEncoded(ctx context.Context, key store.ActorKey, m *manifest, body []byte, v string) (string, error) {
	if !p.lease.live() {
		return "", ErrFenced
	}
	if !m.valid() {
		return "", errors.New("invalid manifest transition")
	}
	return putRawManifest(ctx, p.data, key.Leader(), body, v)
}

// Acquire claims an actor and restores its committed database to path.
func (p *Publisher) Acquire(ctx context.Context, key actor.Key, path string, maxSchema uint32) (actor.Session, actor.Head, error) {
	return p.acquire(ctx, key, path, maxSchema, "")
}

// AcquireEphemeral claims a RAM-only actor's owner and epoch in leader.json
// without restoring anything. Session.Close releases it. An actor that already
// has durable history is refused: its namespace was not always ephemeral.
func (p *Publisher) AcquireEphemeral(ctx context.Context, key actor.Key) (actor.Session, error) {
	s, err := p.own(ctx, key, math.MaxUint32, "", func(s *session) error {
		if s.m.Latest.Head == (actor.Head{}) {
			return nil
		}
		err := errors.New("ephemeral namespace has durable actor history")
		p.tel.Log().Error("cannot activate actor", "namespace", key.Namespace, "error", err)
		return err
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

// AcquireAlarm claims an actor for the alarm identified by hint.
func (p *Publisher) AcquireAlarm(ctx context.Context, key actor.Key, path string, maxSchema uint32, hint string) (actor.Session, actor.Head, error) {
	if hint == "" {
		return nil, actor.Head{}, actor.ErrInvalid
	}
	return p.acquire(ctx, key, path, maxSchema, hint)
}

func (p *Publisher) acquire(ctx context.Context, key actor.Key, path string, maxSchema uint32, hint string) (actor.Session, actor.Head, error) {
	var head actor.Head
	s, err := p.own(ctx, key, maxSchema, hint, func(s *session) (err error) {
		head = s.m.Latest.Head
		if !head.Pos.IsZero() {
			err = s.restore(ctx, path)
		}
		if err == nil && p.CachesImage() {
			err = s.cache(ctx, path)
		}
		// Strong reads need the verified head and ownership guard only.
		// Repair time receipts before advancing the head or snapshot instead.
		// Fresh empty actors just won claim()'s manifest CAS with no restore;
		// skip the redundant post-claim Validate GET.
		if err == nil && !head.Pos.IsZero() {
			err = s.Validate(ctx, head)
		}
		return err
	})
	if err != nil {
		return nil, actor.Head{}, err
	}
	return s, head, nil
}

// own claims key, runs prepare, and releases the claim if either fails.
func (p *Publisher) own(ctx context.Context, key actor.Key, maxSchema uint32, hint string, prepare func(*session) error) (*session, error) {
	k, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return nil, err
	}
	if _, busy := p.active.LoadOrStore(k, true); busy {
		return nil, ErrOwned
	}
	s, err := p.claim(ctx, k, maxSchema, hint)
	if s == nil {
		p.active.Delete(k)
		if errors.Is(err, ErrOwned) || errors.Is(err, ErrFenced) {
			err = errors.Join(actor.ErrMoved, err)
		}
		return nil, classify(err)
	}
	if err == nil {
		err = prepare(s)
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
		defer cancel()
		s.Close(cleanup)
		return nil, classify(err)
	}
	p.active.Store(k, s)
	return s, nil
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
	prior := cloneManifest(m)
	if m.Deleted || err != nil {
		m = manifest{Generation: store.NewID(), Epoch: m.Epoch}
		if p.enableJournal {
			m.Format = manifestFormatV2
		}
	} else if m.Format == manifestFormatV2 && len(m.Journal) > 0 {
		// On takeover, preserve any existing idle .ack observation timestamp;
		// only stamp wall-clock now when no prior confirmation exists.
		last := &m.Journal[len(m.Journal)-1]
		if last.Ref.Started != 0 && last.Observed == 0 {
			obs, obsErr := p.observation(ctx, k, m.Generation, last.Ref)
			switch {
			case obsErr == nil:
				last.Observed = obs
			case errors.Is(obsErr, store.ErrNotFound):
				last.Observed = max(last.Ref.Started, time.Now().UnixNano())
			default:
				return nil, obsErr
			}
		}
	}
	if m.Latest.Head.Schema > maxSchema {
		return nil, errors.New("committed schema exceeds supported version")
	}
	if err := p.lease.eligible(telemetry.WithPurpose(ctx, "claim"), m.Owner); err != nil {
		return nil, err
	}
	m.Owner = p.lease.node
	m.Epoch++
	next, err := p.transition(telemetry.WithPurpose(ctx, "claim"), k, &m, v)
	if errors.Is(err, store.ErrOutcomeUnknown) {
		// Fence a delayed claim on its original guard. Keep any previous
		// history (including a tombstone), or reserve the empty generation.
		if v == "" {
			prior = cloneManifest(m)
		}
		prior.Epoch = m.Epoch
		att := cloneManifest(m)
		return &session{p: p, key: k, m: prior, version: v, attempted: &att}, err
	}
	if err != nil {
		return nil, err
	}
	s := &session{p: p, key: k, m: cloneManifest(m), version: next, maxSchema: maxSchema, tracker: new(ltxlog.Tracker)}
	if m.Format == manifestFormatV2 && len(m.Journal) > 0 {
		last := m.Journal[len(m.Journal)-1]
		if last.Observed != 0 {
			s.confirmed = last.Observed
		}
	}
	return s, nil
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
	released                bool // PublishAndRelease cleared owner; Close still frees image and active entry
	image                   *os.File
	snapshotBytes, logBytes int64
	compacting              chan struct{}
	prepared                *reference // unpublished bridge or staged compaction snapshot
	preparedLogs            int64
	confirmed               int64
	objectCount             int
	idleAck                 *time.Timer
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
	m, _, err := p.read(telemetry.WithPurpose(ctx, "route"), k)
	if errors.Is(err, store.ErrNotFound) || m.Deleted {
		return store.ID{}, 0, 0, nil
	}
	return m.Owner, m.Epoch, m.Latest.Head.Schema, classify(err)
}

// Observe reads a peer heartbeat and reports whether it is currently live.
func (p *Publisher) Observe(ctx context.Context, id store.ID) (Peer, bool, error) {
	peer, err := p.lease.observe(telemetry.WithPurpose(ctx, "lease"), id)
	if errors.Is(err, ErrOwned) {
		return peer, false, nil
	}
	return peer, err == nil, classify(err)
}

// AlarmShards returns the configured alarm shard count in [1, 16].
func (p *Publisher) AlarmShards() int {
	if p.alarmShards <= 0 || p.alarmShards > 16 {
		return 16
	}
	return p.alarmShards
}

// SetGCOwner installs the single-owner GC predicate safely from any goroutine.
func (p *Publisher) SetGCOwner(fn func() bool) {
	if fn == nil {
		p.gcOwner.Store(nil)
		return
	}
	p.gcOwner.Store(&fn)
}

func (s *session) Validate(ctx context.Context, expected actor.Head) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.released || s.tracker == nil || expected != s.m.Latest.Head || !s.p.lease.live() {
		return ErrFenced
	}
	m, v, err := s.p.read(telemetry.WithPurpose(ctx, "validate"), s.key)
	if err != nil {
		return classify(err)
	}
	if !manifestsEqual(m, s.m) || v != s.version || !s.p.lease.live() {
		return ErrFenced
	}
	return ctx.Err()
}

// ValidateLocal verifies session ownership and lease liveness with zero object-store RPCs.
func (s *session) ValidateLocal(expected actor.Head) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.released || s.tracker == nil || expected != s.m.Latest.Head || !s.p.lease.live() {
		return ErrFenced
	}
	return nil
}

const releaseTimeout = 5 * time.Second

func (s *session) Close(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.idleAck != nil {
		s.idleAck.Stop()
		s.idleAck = nil
	}
	if s.image != nil {
		s.image.Close()
	}
	s.tracker = nil
	defer s.p.active.Delete(s.key)
	if s.m.Owner == (store.ID{}) && s.attempted == nil {
		return nil
	}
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
	m := cloneManifest(s.m)
	m.Owner = store.ID{}
	if m.Format == manifestFormatV2 && len(m.Journal) > 0 && s.confirmed != 0 {
		last := &m.Journal[len(m.Journal)-1]
		if last.Observed == 0 && s.confirmed >= last.Ref.Started {
			last.Observed = s.confirmed
		}
	}
	_, err := s.p.transition(telemetry.WithPurpose(ctx, "release"), s.key, &m, s.version)
	if !errors.Is(err, ErrFenced) || s.attempted == nil {
		return err
	}
	// Never adopt an arbitrary newer guard, even for the same boot. Only
	// release the exact transition we sent, preserving its committed head.
	m, v, err := s.p.read(telemetry.WithPurpose(ctx, "release"), s.key)
	if err != nil {
		return err
	}
	if !manifestsEqual(m, *s.attempted) {
		return ErrFenced
	}
	m.Owner = store.ID{}
	_, err = s.p.transition(telemetry.WithPurpose(ctx, "release"), s.key, &m, v)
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
	m.Journal = nil
	m.PrevSeg = nil
	m.Epoch++
	_, err = p.transition(ctx, k, &m, v)
	if err == nil {
		p.retireHint(m.Latest.Head.Alarm)
	}
	return err
}
