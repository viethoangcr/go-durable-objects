package actor

import (
	"cmp"
	"context"
	"errors"
	"hash/maphash"
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/eviction"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	"google.golang.org/protobuf/proto"
)

// Manager schedules actor turns, streams and alarms over a Publisher.
type Manager struct {
	registry     Registry
	pub          Publisher
	opts         Options
	tel          *telemetry.Telemetry
	loading      context.Context
	stopLoading  context.CancelFunc
	fenced       <-chan struct{}
	warming      chan struct{}
	coldRestores chan struct{}
	evictSeed    maphash.Seed

	mu              sync.Mutex
	actors          map[Key]*instance
	lastKnownSize   map[Key]int64
	evictCtrl       *eviction.Controller
	evictPolicy     eviction.Policy
	streams         map[*streamSlot]struct{}
	drainingStreams bool
	bytes           int
	disk            int64
	actualDisk      int64
	open            int
	stop            chan struct{}
	closed          bool
	wg              sync.WaitGroup
	alarms          map[Key]bool
	dirtyActors     atomic.Int64
	lastBand        atomic.Int32
	drainMu         sync.Mutex
	drainErr        error
}

type instance struct {
	m              *Manager
	key            Key
	def            Definition
	inbox          chan *call
	done           chan struct{}
	ready          chan error
	calls          map[*call]int // protected by Manager.mu, through publication
	callers        int           // pins the actor through post-commit effects
	bytes          int
	closed         bool
	last           time.Time
	disk           int64
	actualDisk     int64
	open           bool
	closing        bool
	closeDB        chan struct{}
	flushWB        chan struct{}
	epoch, hits    uint64
	evictEntry     eviction.Entry
	admitted       bool
	hub            streamHub
	coldHint       string
	warmSlot       bool // owned by run until activation succeeds or cleanup finishes
	coldSlot       bool // owned by run until Stage-2 growth reserve or cleanup finishes
	generation     store.ID
	alarmWork      *alarmWork // protected by Manager.mu
	releasing      atomic.Bool
	dirty          atomic.Bool
	dirtySince     atomic.Int64
	state          any
	seedData       []byte
	seedSchema     uint32
	captureHandoff atomic.Bool
	handoffData    []byte
	handoffSchema  uint32
}

type call struct {
	actor          *instance
	ctx            context.Context
	req            *Request
	method         Method
	expires        time.Time
	claimed        atomic.Bool
	result         chan result
	stream         *subscription
	warm           bool
	requireDurable bool
	ran            bool // the handler started; read only after a result arrives
}

type result struct {
	response        *Response
	err             error
	effects         []func(context.Context) error
	events          []*Frame
	ephemeralEvents []*Frame
	requireDurable  bool
}

// NewManager validates the registry and options and starts background sweeps.
func NewManager(registry Registry, pub Publisher, opts Options) (*Manager, error) {
	opts.defaults()
	for ns, def := range registry {
		if cfg := def.Streams; cfg != nil && !cfg.valid() {
			return nil, errors.New("invalid auto-response frame types")
		}
		if def.IdleTTL < 0 {
			return nil, errors.New("idle TTL cannot be negative for namespace " + ns)
		}
		if def.Ephemeral {
			if def.Alarm != nil {
				return nil, errors.New("ephemeral namespace cannot configure alarms: " + ns)
			}
			if def.WriteBehindWindow > 0 {
				return nil, errors.New("ephemeral namespace cannot configure write-behind: " + ns)
			}
			if def.IdempotencyWindow > 0 {
				return nil, errors.New("ephemeral namespace cannot configure idempotency window: " + ns)
			}
			if (def.Snapshot != nil) != (def.Restore != nil) {
				return nil, errors.New("ephemeral namespace must configure both Snapshot and Restore or neither: " + ns)
			}
			for mName, m := range def.Methods {
				if m.RequireDurable || m.LeaseBoundedRead {
					return nil, errors.New("ephemeral method cannot set durable options: " + ns + "." + mName)
				}
			}
		} else {
			if def.RendezvousRouting {
				return nil, errors.New("durable namespace cannot enable RendezvousRouting: " + ns)
			}
			if def.Snapshot != nil || def.Restore != nil {
				return nil, errors.New("durable namespace cannot configure ephemeral Snapshot/Restore: " + ns)
			}
		}
	}
	evictCfg := opts.Eviction.toInternal()
	if pub == nil {
		return nil, errInvalidOptions
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if opts.Dir != "" {
		if err := os.MkdirAll(opts.Dir, 0700); err != nil {
			return nil, err
		}
	}
	tel, err := telemetry.New(telemetry.Options(opts.Observability))
	if err != nil {
		return nil, err
	}
	loading, cancel := context.WithCancel(context.Background())
	cap := eviction.Capacity{
		MaxActors:      opts.Cache.MaxActors,
		MaxOpenDBs:     opts.Cache.MaxOpenDBs,
		MaxDirtyActors: opts.Durability.MaxDirtyActors,
		DiskHighBytes:  opts.Cache.DiskHigh,
		DiskLowBytes:   opts.Cache.DiskLow,
	}
	pol, err := eviction.NewPolicy(opts.Eviction.Policy, cap, evictCfg)
	if err != nil {
		cancel()
		return nil, err
	}
	maxRestores := opts.Eviction.MaxConcurrentRestores
	if maxRestores == 0 && opts.Eviction.Policy != eviction.PolicyStatic {
		maxRestores = max(16, opts.Cache.MaxOpenDBs/4)
	}
	warmingCap := 2
	if opts.Eviction.Policy != eviction.PolicyStatic {
		restoreRes := opts.Cache.RestoreReserveBytes
		if restoreRes <= 0 {
			restoreRes = adaptiveRestoreDefault
		}
		if calc := int(opts.Cache.DiskHigh / (2 * restoreRes) / 2); calc > warmingCap {
			warmingCap = min(calc, 32)
		}
		if maxRestores > 0 && warmingCap > maxRestores {
			warmingCap = maxRestores
		}
	}
	m := &Manager{registry: registry, pub: pub, opts: opts, tel: tel, actors: make(map[Key]*instance),
		lastKnownSize: make(map[Key]int64),
		evictSeed:     maphash.MakeSeed(),
		evictPolicy:   pol,
		warming:       make(chan struct{}, warmingCap),
		loading:       loading, stopLoading: cancel, stop: make(chan struct{}), streams: make(map[*streamSlot]struct{}), alarms: make(map[Key]bool)}
	if opts.Eviction.Policy != eviction.PolicyStatic {
		m.evictCtrl = eviction.NewController(cap, evictCfg)
	}
	if maxRestores > 0 {
		m.coldRestores = make(chan struct{}, maxRestores)
	}
	if p, ok := pub.(interface{ Done() <-chan struct{} }); ok {
		m.fenced = p.Done()
	}
	m.wg.Go(m.sweep)
	return m, nil
}

func (m *Manager) validateKey(ctx context.Context, key Key) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := store.NewActorKey(m.opts.BucketPrefix, key.Namespace, key.ID); err != nil {
		return ErrInvalid
	}
	return nil
}

// HasEpoch reports whether this manager currently holds an active non-closed
// incarnation of key at epoch.
func (m *Manager) HasEpoch(key Key, epoch uint64) bool {
	if epoch == 0 {
		return false
	}
	m.mu.Lock()
	a := m.actors[key]
	ok := a != nil && !a.closed && a.epoch == epoch
	m.mu.Unlock()
	return ok
}

// LocalEpoch returns the epoch of key if this manager currently owns an active,
// non-closing local incarnation.
func (m *Manager) LocalEpoch(key Key) (uint64, bool) {
	m.mu.Lock()
	a := m.actors[key]
	var epoch uint64
	if a != nil && !a.closed && !a.closing && a.epoch != 0 {
		epoch = a.epoch
	}
	m.mu.Unlock()
	return epoch, epoch != 0
}

// HasResident reports whether key currently has an active, non-closed local
// incarnation on this manager (durable or ephemeral).
func (m *Manager) HasResident(key Key) bool {
	m.mu.Lock()
	a := m.actors[key]
	ok := a != nil && !a.closed
	m.mu.Unlock()
	return ok
}

// Sync flushes any buffered provisional write-behind mutations for key through
// the durable CAS output gate and waits for confirmation. It returns nil with
// zero storage calls when key is clean or not resident locally, and ErrInvalid
// on ephemeral namespaces.
func (m *Manager) Sync(ctx context.Context, key Key) error {
	if err := m.validateKey(ctx, key); err != nil {
		return err
	}
	def, ok := m.registry[key.Namespace]
	if !ok {
		return ErrNotFound
	}
	if def.Ephemeral {
		return ErrInvalid
	}
	m.mu.Lock()
	a := m.actors[key]
	if a == nil || a.closed || !a.dirty.Load() {
		m.mu.Unlock()
		return nil
	}
	epoch := a.epoch
	m.mu.Unlock()
	req := &Request{Namespace: key.Namespace, ActorId: key.ID}
	c := &call{
		ctx:            ctx,
		method:         Method{ReadOnly: true, RequireDurable: true, syncOnly: true},
		requireDurable: true,
	}
	_, err := m.runCall(key, req, c, epoch)
	if errors.Is(err, ErrMoved) {
		return nil
	}
	return err
}

// InstallEphemeral activates a new local ephemeral actor pre-seeded with
// snapshot bytes received from a draining peer. It returns ErrConflict if key
// is already resident locally.
func (m *Manager) InstallEphemeral(ctx context.Context, key Key, snapshot []byte, schema uint32) error {
	if err := m.validateKey(ctx, key); err != nil {
		return err
	}
	def, ok := m.registry[key.Namespace]
	if !ok {
		return ErrNotFound
	}
	if !def.Ephemeral {
		return ErrInvalid
	}
	if !m.live() {
		return ErrUnavailable
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return ErrUnavailable
	}
	if existing := m.actors[key]; existing != nil && !existing.closed {
		m.mu.Unlock()
		return ErrConflict
	}
	if m.evictCtrl != nil && m.evictCtrl.IsMemSaturated(eviction.OSSample{}) {
		m.reclaimSlot(false)
		m.mu.Unlock()
		return ErrOverloaded
	}
	if len(m.actors) >= m.opts.Cache.MaxActors {
		m.reclaimSlot(false)
		m.mu.Unlock()
		return ErrOverloaded
	}
	now := m.evictionNow()
	ready := make(chan error, 1)
	a := &instance{
		m:          m,
		key:        key,
		def:        def,
		done:       make(chan struct{}),
		ready:      ready,
		closeDB:    make(chan struct{}, 1),
		flushWB:    make(chan struct{}, 1),
		inbox:      make(chan *call, m.opts.Admission.MaxRequests),
		calls:      make(map[*call]int),
		seedData:   slices.Clone(snapshot),
		seedSchema: schema,
	}
	if def.usesSQLite() {
		if !a.claimEphemeralDBSlot() {
			m.mu.Unlock()
			return ErrOverloaded
		}
	}
	a.last = now
	a.evictEntry = eviction.Entry{
		ID:         m.actorEvictID(key),
		Payload:    a,
		Open:       a.open,
		AdmitTime:  now,
		LastAccess: now,
	}
	a.admitted = true
	m.actors[key] = a
	m.tel.ResidentActors.Set(float64(len(m.actors)))
	m.evictPolicy.OnAdmit(&a.evictEntry, now)
	m.tel.ActorReopens.WithLabelValues("from_cold").Inc()
	m.wg.Add(1)
	go a.runEphemeral()
	m.mu.Unlock()

	select {
	case err := <-ready:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// DrainRendezvousEphemeral quiesces all currently resident Rendezvous-routed
// ephemeral actors hottest-first, captures handoff snapshots for those that
// support state export, and invokes handoff before returning.
func (m *Manager) DrainRendezvousEphemeral(handoff func(Key, []byte, uint32)) {
	m.drainEphemeral(func(a *instance) bool {
		return a.def.Ephemeral && a.def.RendezvousRouting
	}, handoff)
}

// DrainEphemeral quiesces all currently resident ephemeral actors hottest-first,
// captures handoff snapshots for those that support state export (SQLite-backed
// or Snapshot/Restore), and invokes handoff for each exported actor before
// returning. Pure-RAM actors without Snapshot are drained with zero callbacks.
func (m *Manager) DrainEphemeral(handoff func(Key, []byte, uint32)) {
	m.drainEphemeral(func(a *instance) bool {
		return a.def.Ephemeral
	}, handoff)
}

func (m *Manager) drainEphemeral(match func(*instance) bool, handoff func(Key, []byte, uint32)) {
	m.mu.Lock()
	var ephemeral []*instance
	for _, a := range m.actors {
		if !a.closed && match(a) {
			ephemeral = append(ephemeral, a)
		}
	}
	slices.SortFunc(ephemeral, func(a, b *instance) int { return cmp.Compare(b.hits, a.hits) })
	m.mu.Unlock()
	if len(ephemeral) == 0 {
		return
	}
	var releases sync.WaitGroup
	limit := make(chan struct{}, 32)
	for _, a := range ephemeral {
		limit <- struct{}{}
		m.mu.Lock()
		if handoff != nil && (a.def.usesSQLite() || a.def.Snapshot != nil) {
			a.captureHandoff.Store(true)
		}
		a.releasing.Store(true)
		a.drain()
		m.mu.Unlock()
		releases.Go(func() {
			defer func() { <-limit }()
			<-a.done
			if handoff != nil && len(a.handoffData) > 0 {
				handoff(a.key, a.handoffData, a.handoffSchema)
				a.handoffData = nil
			}
		})
	}
	releases.Wait()
}

// Invoke runs one actor request through local activation and ownership checks.
func (m *Manager) Invoke(ctx context.Context, req *Request) (*Response, error) {
	return m.InvokeAt(ctx, req, 0)
}

// InvokeAt pins a known route to an already acquired incarnation. Zero
// permits ordinary cold activation, including the publisher's ownership CAS.
func (m *Manager) InvokeAt(ctx context.Context, req *Request, epoch uint64) (*Response, error) {
	return m.invokeAt(ctx, req, epoch, nil)
}

func (m *Manager) invokeAt(ctx context.Context, req *Request, epoch uint64, stream *subscription) (*Response, error) {
	key := Key{req.GetNamespace(), req.GetActorId()}
	if err := m.validateKey(ctx, key); err != nil {
		return nil, err
	}
	if req.GetMethod() == "" {
		return nil, ErrInvalid
	}
	def, ok := m.registry[key.Namespace]
	if !ok {
		return nil, ErrNotFound
	}
	method := def.Methods[req.Method]
	if method.Handle == nil {
		return nil, ErrNotFound
	}
	if def.Ephemeral && RequireDurableFromContext(ctx) {
		return nil, ErrInvalid
	}
	if !def.Ephemeral && !method.ReadOnly && req.IdempotencyKey == "" {
		return nil, ErrInvalid
	}
	c := &call{ctx: ctx, method: method, stream: stream, requireDurable: RequireDurableFromContext(ctx)}
	res, err := m.runCall(key, req, c, epoch)
	if errors.Is(err, ErrOverloaded) && !c.ran {
		m.tel.Rejections.WithLabelValues("overloaded").Inc()
	}
	return res, err
}

// Warm restores a released actor through normal admission without invoking
// any application method or upgrading its schema.
func (m *Manager) Warm(ctx context.Context, key Key) error {
	return m.WarmIf(ctx, key, nil)
}

// WarmIf checks admission after waiting for restore capacity. The optional
// check runs outside manager locks and must honor ctx.
func (m *Manager) WarmIf(ctx context.Context, key Key, check func() error) error {
	if err := m.validateKey(ctx, key); err != nil {
		return err
	}
	def, ok := m.registry[key.Namespace]
	if !ok {
		return ErrNotFound
	}
	if def.Ephemeral {
		return ErrInvalid
	}
	// Two 2 GiB restore reservations leave room for a foreground cold
	// activation under the default 7 GiB disk budget.
	select {
	case m.warming <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-m.stop:
		return ErrUnavailable
	}
	c := &call{ctx: ctx, warm: true}
	defer func() {
		if c.warm {
			<-m.warming
		}
	}()
	if check != nil {
		if err := check(); err != nil {
			return err
		}
	}
	req := &Request{Namespace: key.Namespace, ActorId: key.ID}
	c.method = Method{ReadOnly: true, Handle: func(context.Context, *Turn, *Request) (*Response, error) { return &Response{}, nil }}
	_, err := m.runCall(key, req, c, 0)
	return err
}

func (m *Manager) invoke(ctx context.Context, key Key, req *Request, method Method, epoch uint64, stream *subscription) (*Response, error) {
	return m.runCall(key, req, &call{
		ctx:            ctx,
		method:         method,
		stream:         stream,
		requireDurable: RequireDurableFromContext(ctx),
	}, epoch)
}

func (m *Manager) runCall(key Key, req *Request, c *call, epoch uint64) (*Response, error) {
	if !m.live() {
		return nil, ErrUnavailable
	}
	ctx := c.ctx
	c.result = make(chan result, 1)
	c.expires = time.Now().Add(m.opts.Admission.MaxWait)
	if err := m.enqueue(key, c, req, epoch); err != nil {
		return nil, err
	}
	defer func() {
		m.mu.Lock()
		c.actor.callers--
		now := m.evictionNow()
		c.actor.last = now
		c.actor.evictEntry.LastAccess = now
		m.mu.Unlock()
		m.wg.Done()
	}()
	// A queue timeout is confirmed non-dispatch only if the caller wins
	// this claim before the turn loop. Once started, wait for publication.
	timeout := time.After(time.Until(c.expires))
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timeout:
			if c.claimed.CompareAndSwap(false, true) {
				return nil, ErrOverloaded
			}
			timeout = nil
		case r := <-c.result:
			if !m.live() {
				return nil, ErrUnavailable
			}
			if r.err != nil {
				return nil, r.err
			}
			for _, effect := range r.effects {
				if err := runEffect(ctx, effect); err != nil && m.opts.OnEffectError != nil {
					m.opts.OnEffectError(key, err)
				}
				// An effect may outlive the lease. Gate the next effect or
				// final reply without undoing the committed receipt.
				if !m.live() {
					return nil, ErrUnavailable
				}
			}
			return r.response, nil
		}
	}
}

func runEffect(ctx context.Context, effect func(context.Context) error) (err error) {
	defer func() {
		if recover() != nil {
			err = ErrUnavailable
		}
	}()
	return effect(ctx)
}

// Insert the loading instance before opening SQLite. Concurrent cold calls
// share its bounded queue and exactly one acquisition, including on failure.
func (m *Manager) enqueue(key Key, c *call, req *Request, epoch uint64) error {
	size := proto.Size(req)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := c.ctx.Err(); err != nil {
		return err
	}
	if m.closed {
		return ErrUnavailable
	}
	a := m.actors[key]
	if s := c.stream; s != nil && s.actor != nil && s.actor != a {
		return ErrMoved
	}
	if epoch != 0 && (a == nil || a.closed || a.epoch != epoch) {
		return ErrMoved
	}
	if size > m.opts.Admission.MaxTotalBytes-m.bytes || size > m.opts.Admission.MaxBytes {
		return ErrOverloaded
	}
	now := m.evictionNow()
	coldAdmit := false
	wasWarmReopen := false
	if a == nil {
		if m.evictCtrl != nil && m.evictCtrl.IsMemSaturated(eviction.OSSample{}) {
			m.reclaimSlot(false)
			return ErrOverloaded
		}
		if len(m.actors) >= m.opts.Cache.MaxActors {
			m.reclaimSlot(false)
			return ErrOverloaded
		}
		def := m.registry[key.Namespace]
		coldSlot := false
		if !def.Ephemeral && m.coldRestores != nil {
			select {
			case m.coldRestores <- struct{}{}:
				coldSlot = true
			default:
				return ErrOverloaded
			}
		}
		a = &instance{m: m, key: key, def: def, done: make(chan struct{}), coldHint: c.method.alarmHint,
			closeDB: make(chan struct{}, 1), flushWB: make(chan struct{}, 1),
			inbox: make(chan *call, m.opts.Admission.MaxRequests), calls: make(map[*call]int)}
		if def.Ephemeral {
			if def.usesSQLite() && !a.claimEphemeralDBSlot() {
				return ErrOverloaded
			}
		} else if !a.claimSlot() {
			if coldSlot {
				<-m.coldRestores
			}
			return ErrOverloaded
		}
		// A shared restore can outlive the initiating caller's deadline.
		a.warmSlot, c.warm = c.warm, false
		a.coldSlot = coldSlot
		a.last = now
		a.evictEntry = eviction.Entry{
			ID:         m.actorEvictID(key),
			Payload:    a,
			Open:       a.open,
			AdmitTime:  now,
			LastAccess: now,
		}
		a.admitted = true
		m.actors[key] = a
		m.tel.ResidentActors.Set(float64(len(m.actors)))
		m.evictPolicy.OnAdmit(&a.evictEntry, now)
		coldAdmit = true
		m.tel.ActorReopens.WithLabelValues("from_cold").Inc()
		m.wg.Add(1)
		if def.Ephemeral {
			go a.runEphemeral()
		} else {
			go a.run()
		}
	} else if c.warm {
		// Joining an existing activation consumes no new restore capacity.
		c.warm = false
		<-m.warming
	}
	if a.closed {
		return ErrUnavailable
	}
	if a.closing {
		return ErrOverloaded
	}
	// Publication frees a mailbox slot. Effects still pin eviction but may
	// themselves call this actor, including with a single mailbox slot.
	if len(a.calls) >= m.opts.Admission.MaxRequests || size > m.opts.Admission.MaxBytes-a.bytes {
		return ErrOverloaded
	}
	if !a.open && a.def.usesSQLite() {
		if a.def.Ephemeral {
			if !a.claimEphemeralDBSlot() {
				return ErrOverloaded
			}
		} else if !a.claimSlot() {
			return ErrOverloaded
		}
		wasWarmReopen = true
	}
	c.req = proto.CloneOf(req)
	c.actor = a
	if s := c.stream; s != nil && s.actor == nil {
		s.actor = a
		a.hub.accept(s)
	}
	a.callers++
	a.hits++
	a.last = now
	a.evictEntry.LastAccess = now
	a.evictEntry.Hits = a.hits
	if a.evictEntry.HitHint < eviction.MaxHitHint {
		a.evictEntry.HitHint++
	}
	if !coldAdmit {
		m.evictPolicy.OnHit(&a.evictEntry, wasWarmReopen, now)
	}
	m.wg.Add(1)
	a.calls[c] = size
	a.bytes += size
	m.bytes += size
	m.tel.Pending.Add(float64(size))
	a.inbox <- c
	return nil
}

func (a *instance) reserve(c *call, n int) bool {
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	if n > a.m.opts.Admission.MaxBytes-a.bytes || n > a.m.opts.Admission.MaxTotalBytes-a.m.bytes {
		return false
	}
	if c != nil {
		a.calls[c] += n
	}
	a.bytes += n
	a.m.bytes += n
	a.m.tel.Pending.Add(float64(n))
	return true
}

// releaseLocked drops discarded work while retaining any live request.
func (a *instance) releaseLocked(c *call, keep int) {
	n := a.calls[c] - keep
	a.calls[c] = keep
	a.bytes -= n
	a.m.bytes -= n
	a.m.tel.Pending.Sub(float64(n))
}

func (a *instance) reply(c *call, r result) {
	a.m.mu.Lock()
	a.releaseLocked(c, 0)
	delete(a.calls, c)
	now := a.m.evictionNow()
	a.last = now
	a.evictEntry.LastAccess = now
	a.m.mu.Unlock()
	c.result <- r
}

// replyProvisional completes caller c while retaining retain bytes of
// unpublished LTX payload against actor and pod memory budgets until flushed.
func (a *instance) replyProvisional(c *call, r result, retain int) {
	a.m.mu.Lock()
	a.releaseLocked(c, 0)
	delete(a.calls, c)
	if retain > 0 {
		a.bytes += retain
		a.m.bytes += retain
		a.m.tel.Pending.Add(float64(retain))
	}
	now := a.m.evictionNow()
	a.last = now
	a.evictEntry.LastAccess = now
	a.m.mu.Unlock()
	c.result <- r
}

func (a *instance) releaseRetained(n int) {
	if n <= 0 {
		return
	}
	a.m.mu.Lock()
	a.bytes -= n
	a.m.bytes -= n
	a.m.tel.Pending.Sub(float64(n))
	a.m.mu.Unlock()
}

func (m *Manager) isClosed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closed
}

// finish runs after all publication and local cleanup. A retry seeing the
// failure can immediately start a fresh activation from committed history.
func (a *instance) finish(failure error) {
	m := a.m
	m.mu.Lock()
	now := m.evictionNow()
	delete(m.actors, a.key)
	m.tel.ResidentActors.Set(float64(len(m.actors)))
	if a.admitted {
		m.evictPolicy.OnEvictT2(&a.evictEntry, now)
		a.admitted = false
	}
	if a.open {
		m.open--
	}
	m.disk -= a.disk
	m.actualDisk -= a.actualDisk
	a.actualDisk = 0
	m.bytes -= a.bytes
	m.tel.Pending.Sub(float64(a.bytes))
	m.mu.Unlock()
	a.releaseWarmSlot()
	a.releaseColdSlot()
	for c := range a.calls {
		c.result <- result{err: failure}
	}
	close(a.done)
	m.wg.Done()
}

func (a *instance) drain() {
	if !a.closed {
		a.closed = true
		close(a.inbox)
	}
}

// Evict closes an idle actor. An active or queued invocation pins its instance.
func (m *Manager) Evict(key Key) bool {
	m.mu.Lock()
	a := m.actors[key]
	if a == nil || !a.evictable() {
		m.mu.Unlock()
		return false
	}
	a.releasing.Store(true)
	a.drain()
	m.mu.Unlock()
	<-a.done
	return true
}

// Close stops admission and drains accepted calls through the output gate.
func (m *Manager) Close() {
	m.Drain(nil)
}

// Drain stops admission, then releases the hottest instances first. A
// successor still has to win its own conditional claim after release.
func (m *Manager) Drain(handoff func(Key)) {
	_ = m.DrainErr(handoff)
}

// DrainErr behaves like Drain and returns any flush or release failure
// observed while draining dirty write-behind actors.
func (m *Manager) DrainErr(handoff func(Key)) error {
	m.DrainStreams(context.Background(), 0)
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		close(m.stop)
	}
	actors := slices.SortedFunc(maps.Values(m.actors), func(a, b *instance) int { return cmp.Compare(b.hits, a.hits) })
	m.mu.Unlock()
	// A long cold restore has no speculative handler commits. Preserve
	// the original drain allowance rather than blocking shutdown for hours.
	timer := time.AfterFunc(30*time.Second, m.stopLoading)
	defer timer.Stop()
	// Phase 1: release all resident actors first so slow best-effort handoff
	// RPCs cannot head-of-line block releases past worker slot #32.
	var releases sync.WaitGroup
	limit := make(chan struct{}, 32)
	handoffKeys := make([]Key, 0, len(actors))
	var handoffMu sync.Mutex
	var handoffNeeded []bool
	if handoff != nil {
		handoffNeeded = make([]bool, len(actors))
	}
	for i, a := range actors {
		limit <- struct{}{}
		m.mu.Lock()
		a.releasing.Store(true)
		a.drain()
		m.mu.Unlock()
		releases.Go(func() {
			defer func() { <-limit }()
			<-a.done
			if handoff != nil && !a.def.Ephemeral && a.epoch != 0 {
				handoffMu.Lock()
				handoffNeeded[i] = true
				handoffMu.Unlock()
			}
		})
	}
	releases.Wait()
	m.wg.Wait()
	m.stopLoading()
	// Phase 2: send best-effort handoff RPCs hottest-first on a separate pool.
	if handoff != nil {
		for i, a := range actors {
			if handoffNeeded[i] {
				handoffKeys = append(handoffKeys, a.key)
			}
		}
		var transfers sync.WaitGroup
		for _, key := range handoffKeys {
			limit <- struct{}{}
			transfers.Go(func() {
				defer func() { <-limit }()
				handoff(key)
			})
		}
		transfers.Wait()
	}
	m.drainMu.Lock()
	err := m.drainErr
	m.drainMu.Unlock()
	return err
}

func (m *Manager) recordDrainErr(err error) {
	if err == nil {
		return
	}
	m.drainMu.Lock()
	m.drainErr = errors.Join(m.drainErr, err)
	m.drainMu.Unlock()
}
