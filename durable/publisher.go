// Package durable publishes SQLite actor batches to object storage: Cloudflare
// R2, Amazon S3 or Azure Blob.
package durable

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// CompactionConfig sets when background compaction replaces an actor's batches
// with a snapshot. A zero field takes its default.
type CompactionConfig struct {
	Ratio      float64 // batch bytes per snapshot byte, 1..4 (default 1)
	MinBytes   int64   // batch bytes below which Ratio does not apply (default 1 MiB)
	MinObjects int     // batch and segment objects, or 5 per snapshot MiB if more (default 32)
}

// FormatConfig tunes how batches are stored. The zero value matches the godo
// server. It affects writes only: every combination can read the others.
type FormatConfig struct {
	// DisableInline stores small LTX deltas as separate objects instead of in
	// the manifest.
	DisableInline bool
	// IdleConfirmDelay delays confirming an idle journal boundary (default 2s).
	IdleConfirmDelay time.Duration
}

// ConcurrencyConfig bounds simultaneous object-store uploads and restores.
type ConcurrencyConfig struct {
	// MaxUploads bounds concurrent publications (0 defaults to 64, range 1..512).
	MaxUploads int
	// MaxRestores bounds concurrent restores (0 defaults to 32, range 1..256).
	MaxRestores int
}

// RetentionConfig sets how much history actors keep for point-in-time recovery.
type RetentionConfig struct {
	// PITRDays is how many days back an actor can be restored, 0..30. Zero keeps only
	// the newest version. An actor takes the setting of the node that claims it, and
	// saves stay as long as any setting promised that covered them.
	PITRDays int
}

const maxPITRDays = 30

// Config selects the object-store backend, lease/peer identity, and subsystem
// tuning for a durable Publisher.
type Config struct {
	Store      StoreConfig
	Peer       Peer
	LeaseTTL   time.Duration // 15–60s (default 20s)
	Compaction CompactionConfig
	Format     FormatConfig
	Limits     ConcurrencyConfig
	Retention  RetentionConfig
	// Observability selects the logger, metrics registerer and tracing used by
	// the publisher. The zero value uses the process-wide defaults.
	Observability actor.ObservabilityOptions
}

// Publisher owns actor claims, publications, recovery, compaction and retention.
type Publisher struct {
	data              store.Store
	tel               *telemetry.Telemetry
	prefix            string
	lease             lease
	active            sync.Map // one local activation per actor, including during restore
	restores, uploads chan struct{}
	releases          chan struct{}
	ratio             float64
	minCompactBytes   int64
	minCompactObjects int
	journalEntries    int // see maxJournalEntries
	maintCtx          context.Context
	maintenance       context.CancelFunc
	workers           sync.WaitGroup
	budget            stagingBudget
	readAhead         atomic.Int64 // bytes, see maxReadAheadBytes
	aheadReads        atomic.Int64 // see maxAheadReads
	held              atomic.Int64 // bytes, see maxHeldBytes
	enableInline      bool
	idleConfirmDelay  time.Duration
	clockError        time.Duration
	window            time.Duration // how much history new saves get, or 0
	replaced          chan string
	pace              pace
	retiredHints      chan string
	gcRouter          atomic.Pointer[gcRouter]
	alarms            alarmTimers
	schemas           atomic.Pointer[map[string]*schemaGuard] // by namespace hash; nil until CheckSchemas
}

func (c *Config) defaults() {
	if c.LeaseTTL == 0 {
		c.LeaseTTL = 20 * time.Second
	}
	if c.Compaction.Ratio == 0 {
		c.Compaction.Ratio = 1
	}
	if c.Compaction.MinBytes == 0 {
		c.Compaction.MinBytes = 1 << 20
	}
	if c.Compaction.MinObjects == 0 {
		c.Compaction.MinObjects = 32
	}
	if c.Format.IdleConfirmDelay == 0 {
		c.Format.IdleConfirmDelay = 2 * time.Second
	}
	if c.Limits.MaxUploads == 0 {
		c.Limits.MaxUploads = 64
	}
	if c.Limits.MaxRestores == 0 {
		c.Limits.MaxRestores = 32
	}
}

var errStoreRequired = errors.New("durable storage config is required")

// IsZero reports whether c has no storage backend or durable tuning configured.
func (c Config) IsZero() bool {
	return c.Store == nil && c.Peer.IsZero() && c.LeaseTTL == 0 &&
		c.Compaction == (CompactionConfig{}) && c.Format == (FormatConfig{}) &&
		c.Limits == (ConcurrencyConfig{}) && c.Retention == (RetentionConfig{})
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
	if c.Limits.MaxUploads < 0 || c.Limits.MaxUploads > 512 {
		return errors.New("max concurrent uploads must be in [1, 512]")
	}
	if c.Limits.MaxRestores < 0 || c.Limits.MaxRestores > 256 {
		return errors.New("max concurrent restores must be in [1, 256]")
	}
	if c.Retention.PITRDays < 0 || c.Retention.PITRDays > maxPITRDays {
		return fmt.Errorf("PITR window must be in [0, %d] days", maxPITRDays)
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
// before returning. Call CheckSchemas before activating actors. Stop serving on
// Done; drain the manager before Close.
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
	data, control, err := cfg.Store.openStores()
	if err != nil {
		return nil, err
	}
	data.SetTelemetry(tel)
	control.SetTelemetry(tel)
	p, err := startPeer(ctx, data, control, cfg.Store.storePrefix(), cfg, tel)
	if err != nil {
		return nil, err
	}
	p.clockError = r2ClockError
	p.runMaintenance(cfg.Compaction.Ratio)
	return p, nil
}

// apply sets the tuning in cfg, whose defaults must already be filled in.
func (p *Publisher) apply(cfg Config) {
	p.enableInline = !cfg.Format.DisableInline
	p.idleConfirmDelay = cfg.Format.IdleConfirmDelay
	p.minCompactBytes = cfg.Compaction.MinBytes
	p.minCompactObjects = cfg.Compaction.MinObjects
	p.window = time.Duration(cfg.Retention.PITRDays) * 24 * time.Hour
	p.uploads = make(chan struct{}, cfg.Limits.MaxUploads)
	p.restores = make(chan struct{}, cfg.Limits.MaxRestores)
}

func startPeer(ctx context.Context, data, control store.Store, prefix string, cfg Config, tel *telemetry.Telemetry) (*Publisher, error) {
	if err := validateLeaseTTL(cfg.LeaseTTL); err != nil {
		return nil, err
	}
	if _, err := store.NewActorKey(prefix, "x", "x"); err != nil {
		return nil, err
	}
	tel = cmp.Or(tel, telemetry.Detached())
	p := &Publisher{
		retiredHints:   make(chan string, 256),
		replaced:       make(chan string, replacedQueue),
		journalEntries: maxJournalEntries,
		pace:           pace{day: 24 * time.Hour, margin: time.Hour},
		data:           data,
		tel:            tel,
		prefix:         prefix,
		lease:          lease{store: control, ttl: cfg.LeaseTTL, self: cfg.Peer, tel: tel},
		releases:       make(chan struct{}, 256),
	}
	p.apply(cfg)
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
	Format     int            `json:"format,omitzero"` // always manifestFormat; v1 had no such field
	Transition store.ID       `json:"transition_id"`
	Generation store.ID       `json:"generation"`
	Owner      store.ID       `json:"owner"`
	Epoch      uint64         `json:"epoch"`
	Deleted    bool           `json:"deleted"`
	Snapshot   reference      `json:"snapshot"`
	Latest     reference      `json:"latest"`
	PrevSeg    *segRef        `json:"prev_seg,omitzero"`
	Journal    []journalEntry `json:"journal,omitempty"`
	History    historyRule    `json:"history,omitzero"`
}

func putJSON(ctx context.Context, st store.Store, key string, value any, version string) (string, error) {
	body, err := json.Marshal(value, json.Deterministic(true))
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
	if err != nil {
		return manifest{}, "", fmt.Errorf("invalid actor manifest: %w", err)
	}
	if v == "" {
		return manifest{}, "", errors.New("actor manifest has no version")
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
	// Fresh empty actors just won claim()'s manifest CAS with no restore;
	// skip the redundant post-claim Validate GET.
	if err == nil && !head.Pos.IsZero() {
		err = s.Validate(ctx, head)
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
		defer cancel()
		s.Close(cleanup)
		return nil, actor.Head{}, classify(err)
	}
	p.active.Store(k, s)
	if head.Alarm != hint { // otherwise the caller delivers it now
		p.setAlarmTimer(head.Alarm)
	}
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
	prior := cloneManifest(m)
	if m.Deleted || err != nil {
		m = manifest{Format: manifestFormat, Generation: store.NewID(), Epoch: m.Epoch}
	} else if len(m.Journal) > 0 {
		// On takeover, preserve any existing idle .ack observation timestamp;
		// only stamp wall-clock now when no prior confirmation exists.
		last := &m.Journal[len(m.Journal)-1]
		if last.Observed == 0 {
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
	if err := p.schemaGuard(k).check(ctx, int(m.Latest.Head.Schema)); err != nil {
		return nil, err
	}
	if err := p.lease.eligible(telemetry.WithPurpose(ctx, "claim"), m.Owner); err != nil {
		return nil, err
	}
	fetch := p.prefetch(ctx, k, m)
	m.Owner = p.lease.node
	m.Epoch++
	p.promise(&m)
	next, err := p.transition(telemetry.WithPurpose(ctx, "claim"), k, &m, v)
	if err != nil {
		fetch.stop()
	}
	if errors.Is(err, store.ErrOutcomeUnknown) {
		// Fence a delayed claim on its original guard. Keep any previous
		// history (including a tombstone), or reserve the empty generation.
		if v == "" {
			prior = cloneManifest(m)
		}
		prior.Epoch = m.Epoch
		att := cloneManifest(m)
		return &session{mu: newMutex(), p: p, key: k, m: prior, version: v, attempted: &att}, err
	}
	if err != nil {
		return nil, err
	}
	s := &session{mu: newMutex(), p: p, key: k, m: cloneManifest(m), version: next, maxSchema: maxSchema, tracker: new(ltxlog.Tracker), fetch: fetch}
	if len(m.Journal) > 0 {
		last := m.Journal[len(m.Journal)-1]
		if last.Observed != 0 {
			s.confirmed = last.Observed
		}
	}
	return s, nil
}

var (
	_ actor.LeaseWatcher   = (*Publisher)(nil)
	_ actor.AlarmPublisher = (*Publisher)(nil)
	_ actor.ImageCacher    = (*Publisher)(nil)
	_ actor.OwnedSession   = (*session)(nil)
	_ actor.LocalValidator = (*session)(nil)
	_ actor.FinalPublisher = (*session)(nil)
	_ actor.WritePreparer  = (*session)(nil)
)

// mutex is a lock whose holder can sleep in a test with virtual time: that clock stands
// still while anyone waits for a sync.Mutex.
type mutex chan struct{}

func newMutex() mutex { return make(mutex, 1) }

func (m mutex) Lock()   { m <- struct{}{} }
func (m mutex) Unlock() { <-m }

func (m mutex) TryLock() bool {
	select {
	case m <- struct{}{}:
		return true
	default:
		return false
	}
}

// The publication lane and snapshot installation share the same CAS guard.
type session struct {
	mu            mutex
	p             *Publisher
	key           store.ActorKey
	m             manifest
	version       string
	maxSchema     uint32
	tracker       *ltxlog.Tracker
	attempted     *manifest // exact bytes of an unresolved claim or publication
	closed        bool
	released      bool // PublishAndRelease cleared owner; Close still frees image and active entry
	image         *os.File
	snapshotBytes int64
	tail          // after the snapshot
	compacting    chan struct{}
	prepared      *reference // staged snapshot that the next write or release installs
	frozen        tail       // what the newest snapshot, maybe not yet installed, covers
	frozenBatch   uint64
	confirmed     int64
	objectCount   int         // without the files that the next segment takes in
	segments      []segRef    // not covered by the snapshot, newest first
	fetch         *fetcher    // from claim to restore
	reminded      time.Time   // a cleanup reminder exists for this time; only stage uses it
	objects       []object    // in use, see remember
	unneeded      reference   // the snapshot that history does not need, once it is replaced
	waiting       atomic.Bool // maintenance waits for mu or makes a snapshot
	idleAck       *time.Timer
	lastCommit    time.Time
	ewmaGap       time.Duration
	sealing       bool // startPreSeal runs
	preparedSeg   *preparedSeal
	saves         int   // by this session
	held          int64 // part of Publisher.held
}

// tail is the size of a number of batches.
type tail struct {
	logBytes    int64 // what a restore replays
	storedBytes int64 // what a restore reads, compressed
}

type preparedSeal struct {
	sr       segRef
	maxBatch uint64
	lastRef  reference
	prevSeg  *segRef
}

func (s *session) Epoch() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m.Epoch
}

func (s *session) AlarmGeneration() [16]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m.Generation
}

// owner reads the current route, never a LIST result. A cold route still
// needs Acquire to recheck eligibility and CAS the exact manifest.
func (p *Publisher) owner(ctx context.Context, key actor.Key) (NodeID, uint64, uint32, error) {
	k, err := store.NewActorKey(p.prefix, key.Namespace, key.ID)
	if err != nil {
		return NodeID{}, 0, 0, actor.ErrInvalid
	}
	m, _, err := p.read(telemetry.WithPurpose(ctx, "route"), k)
	if errors.Is(err, store.ErrNotFound) || m.Deleted {
		return NodeID{}, 0, 0, nil
	}
	return NodeID(m.Owner), m.Epoch, m.Latest.Head.Schema, classify(err)
}

// observe reads a peer heartbeat and reports whether it is currently live.
func (p *Publisher) observe(ctx context.Context, id NodeID) (Peer, bool, error) {
	peer, err := p.lease.observe(telemetry.WithPurpose(ctx, "lease"), store.ID(id))
	if errors.Is(err, ErrOwned) {
		return peer, false, nil
	}
	return peer, err == nil, classify(err)
}

// setGCRouter installs what decides which node deletes what, from any goroutine.
func (p *Publisher) setGCRouter(r gcRouter) { p.gcRouter.Store(&r) }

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
	s.discardPreparedSeg()
	s.countHeld(nil)
	if s.idleAck != nil {
		s.idleAck.Stop()
		s.idleAck = nil
	}
	if s.image != nil {
		s.image.Close()
	}
	s.tracker = nil
	defer s.p.active.Delete(s.key)
	if s.released {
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
	if s.prepared != nil {
		m.Snapshot = *s.prepared
	}
	if len(m.Journal) > 0 && s.confirmed != 0 {
		last := &m.Journal[len(m.Journal)-1]
		if last.Observed == 0 && s.confirmed >= last.Ref.Started {
			last.Observed = s.confirmed
		}
	}
	_, err := s.p.transition(telemetry.WithPurpose(ctx, "release"), s.key, &m, s.version)
	if err == nil && s.prepared != nil {
		s.deleteOlder(m)
	}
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
	ctx, stop := context.WithTimeout(ctx, p.pace.margin/2)
	defer stop()
	if err := p.remind(ctx, k, p.cleanupDue(time.Now(), 0)); err != nil {
		return err
	}
	_, err = p.transition(ctx, k, &m, v)
	if err == nil {
		p.alarmReplaced(m.Latest.Head.Alarm, "")
	}
	return err
}
