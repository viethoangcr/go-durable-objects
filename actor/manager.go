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
	caps         publisherCaps // resolved from pub in NewManager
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
	alarms          map[Key]*alarmFlight
	dirtyActors     atomic.Int64
	lastBand        atomic.Int32
	drainMu         sync.Mutex
	drainErr        error
}

type instance struct {
	m           *Manager
	key         Key
	def         Definition
	inbox       chan *call
	done        chan struct{}
	calls       map[*call]int // protected by Manager.mu, through publication
	callers     int           // pins the actor through post-commit effects
	bytes       int
	closed      bool
	last        time.Time
	disk        int64
	actualDisk  int64
	open        bool
	closing     bool
	closeDB     chan struct{}
	flushWB     chan struct{}
	epoch, hits uint64
	evictEntry  eviction.Entry
	admitted    bool
	hub         streamHub
	coldHint    string
	warmSlot    bool // owned by run until activation succeeds or cleanup finishes
	coldSlot    bool // owned by run until Stage-2 growth reserve or cleanup finishes
	generation  store.ID
	alarmWork   *alarmWork // protected by Manager.mu
	releasing   atomic.Bool
	dirty       atomic.Bool
	dirtySince  atomic.Int64
	dbBytes     atomic.Int64 // database size at the last local commit

	migrationLogged bool // turn loop only
	loggedSize      int  // sizeLevel already logged; run and turn loop only
}

type call struct {
	actor   *instance
	ctx     context.Context
	req     *Request
	method  Method
	expires time.Time
	claimed atomic.Bool
	result  chan result
	stream  *subscription
	warm    bool
	ran     bool        // the handler started; read only after a result arrives
	unsaved atomic.Bool // the turn ran, but failed before publication
}

type result struct {
	response *Response
	err      error
	effects  []func(context.Context) error
	events   []*Frame
	// ephemeral frames go out with the reply, durable or provisional.
	ephemeral []*Frame
}

// NewManager validates the registry and options and starts background sweeps.
func NewManager(registry Registry, pub Publisher, opts Options) (*Manager, error) {
	opts.defaults()
	for _, def := range registry {
		if cfg := def.Streams; cfg != nil && !cfg.valid() {
			return nil, errors.New("invalid auto-response frame types")
		}
	}
	evictCfg := opts.Eviction.toInternal()
	if pub == nil {
		return nil, errNilPublisher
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
	m := &Manager{registry: registry, pub: pub, caps: publisherCapsOf(pub), opts: opts, tel: tel, actors: make(map[Key]*instance),
		lastKnownSize: make(map[Key]int64),
		evictSeed:     maphash.MakeSeed(),
		evictPolicy:   pol,
		warming:       make(chan struct{}, warmingCap),
		loading:       loading, stopLoading: cancel, stop: make(chan struct{}), streams: make(map[*streamSlot]struct{}), alarms: make(map[Key]*alarmFlight)}
	if opts.Eviction.Policy != eviction.PolicyStatic {
		m.evictCtrl = eviction.NewController(cap, evictCfg)
	}
	if maxRestores > 0 {
		m.coldRestores = make(chan struct{}, maxRestores)
	}
	if m.caps.lease != nil {
		m.fenced = m.caps.lease.Done()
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

// hasEpoch reports whether this manager currently holds an active non-closed
// incarnation of key at epoch.
func (m *Manager) hasEpoch(key Key, epoch uint64) bool {
	if epoch == 0 {
		return false
	}
	m.mu.Lock()
	a := m.actors[key]
	ok := a != nil && !a.closed && a.epoch == epoch
	m.mu.Unlock()
	return ok
}

// localEpoch returns the epoch of key if this manager currently owns an active,
// non-closing local incarnation.
func (m *Manager) localEpoch(key Key) (uint64, bool) {
	m.mu.Lock()
	a := m.actors[key]
	var epoch uint64
	if a != nil && !a.closed && !a.closing && a.epoch != 0 {
		epoch = a.epoch
	}
	m.mu.Unlock()
	return epoch, epoch != 0
}

// Invoke runs one actor request through local activation and ownership checks.
func (m *Manager) Invoke(ctx context.Context, req *Request) (*Response, error) {
	return m.invokeAt(ctx, req, 0, nil)
}

func (m *Manager) invokeAt(ctx context.Context, req *Request, epoch uint64, stream *subscription) (*Response, error) {
	key := Key{req.GetNamespace(), req.GetActorId()}
	if err := m.validateKey(ctx, key); err != nil {
		return nil, err
	}
	if req.GetMethod() == "" {
		return nil, ErrInvalid
	}
	method := m.registry[key.Namespace].Methods[req.Method]
	if method.Handle == nil {
		return nil, ErrNotFound
	}
	if !method.ReadOnly && req.IdempotencyKey == "" {
		return nil, ErrInvalid
	}
	c := &call{ctx: ctx, method: method, stream: stream}
	res, err := m.runCall(key, req, c, epoch)
	if errors.Is(err, ErrOverloaded) && !c.ran {
		m.tel.Rejections.WithLabelValues("overloaded").Inc()
	}
	return res, err
}

// Warm restores a released actor through normal admission without invoking
// any application method or upgrading its schema.
func (m *Manager) Warm(ctx context.Context, key Key) error {
	return m.warmIf(ctx, key, nil)
}

// warmIf checks admission after waiting for restore capacity. The optional
// check runs outside manager locks and must honor ctx.
func (m *Manager) warmIf(ctx context.Context, key Key, check func() error) error {
	if err := m.validateKey(ctx, key); err != nil {
		return err
	}
	if _, ok := m.registry[key.Namespace]; !ok {
		return ErrNotFound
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
	c.method = Method{ReadOnly: true, storedSchema: true, Handle: func(context.Context, *Turn, *Request) (*Response, error) { return &Response{}, nil }}
	_, err := m.runCall(key, req, c, 0)
	return err
}

func (m *Manager) invoke(ctx context.Context, key Key, req *Request, method Method, epoch uint64, stream *subscription) (*Response, error) {
	return m.runCall(key, req, &call{ctx: ctx, method: method, stream: stream}, epoch)
}

func (m *Manager) runCall(key Key, req *Request, c *call, epoch uint64) (*Response, error) {
	ctx := c.ctx
	c.result = make(chan result, 1)
	c.expires = time.Now().Add(m.opts.Admission.MaxWait)
	timeout := time.After(m.opts.Admission.MaxWait)
	for {
		if !m.live() {
			return nil, ErrUnavailable
		}
		err := m.enqueue(key, c, req, epoch)
		if err == nil {
			break
		}
		if err != errEvicting {
			return nil, err
		}
		select {
		case <-c.actor.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timeout:
			return nil, ErrOverloaded
		}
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
				if err := m.runCallback(ctx, key, "effect panicked", effect); err != nil {
					m.effectFailed(key, err)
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

// errEvicting means that the call was not admitted because its actor is being
// evicted while idle. Try again once c.actor is done.
var errEvicting = errors.New("actor is being evicted")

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
	if a != nil && a.closed {
		// A failed actor rejects calls: its alarm callback may make one, and the
		// actor waits for that callback.
		if !a.releasing.Load() {
			return ErrUnavailable
		}
		if a.callers >= m.opts.Admission.MaxRequests || size > m.opts.Admission.MaxBytes-a.bytes {
			return ErrOverloaded
		}
		a.callers++
		a.bytes += size // until finish
		m.bytes += size
		m.tel.Pending.Add(float64(size))
		c.actor = a
		return errEvicting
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
		coldSlot := false
		if m.coldRestores != nil {
			select {
			case m.coldRestores <- struct{}{}:
				coldSlot = true
			default:
				return ErrOverloaded
			}
		}
		def := m.registry[key.Namespace]
		if def.IdempotencyWindow == 0 {
			def.IdempotencyWindow = DefaultIdempotencyWindow
		}
		a = &instance{m: m, key: key, def: def, done: make(chan struct{}), coldHint: c.method.alarmHint,
			closeDB: make(chan struct{}, 1), flushWB: make(chan struct{}, 1),
			inbox: make(chan *call, m.opts.Admission.MaxRequests), calls: make(map[*call]int)}
		if !a.claimSlot() {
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
			Open:       true,
			LastAccess: now,
		}
		a.admitted = true
		m.actors[key] = a
		m.tel.ResidentActors.Set(float64(len(m.actors)))
		m.evictPolicy.OnAdmit(&a.evictEntry, now)
		coldAdmit = true
		m.tel.ActorReopens.WithLabelValues("from_cold").Inc()
		m.wg.Add(1)
		go a.run()
	} else if c.warm {
		// Joining an existing activation consumes no new restore capacity.
		c.warm = false
		<-m.warming
	}
	// Publication frees a mailbox slot. Effects still pin eviction but may
	// themselves call this actor, including with a single mailbox slot.
	if len(a.calls) >= m.opts.Admission.MaxRequests || size > m.opts.Admission.MaxBytes-a.bytes {
		return ErrOverloaded
	}
	if !a.open {
		if !a.claimSlot() {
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

// tooLarge reports whether c could not reserve n more bytes even on an idle node.
func (a *instance) tooLarge(c *call, n int) bool {
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	return a.calls[c]+n > min(a.m.opts.Admission.MaxBytes, a.m.opts.Admission.MaxTotalBytes)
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

// replyNow completes a call that needs no publication, sending its ephemeral
// frames first.
func (a *instance) replyNow(c *call, r result) {
	for _, event := range r.ephemeral {
		a.hub.broadcast(event)
	}
	a.reply(c, r)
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
	_ = m.Drain(nil)
}

// Drain stops admission, flushes write-behind turns and releases every actor. It
// then calls handoff, if any, for each released actor, the hottest first. A
// successor still has to win its own conditional claim. Drain returns the
// failures to publish pending turns. It does not report a failed release of an
// actor that had nothing to publish.
func (m *Manager) Drain(handoff func(Key)) error {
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
			if handoff != nil && a.epoch != 0 {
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

func (m *Manager) recordDrainError(err error) {
	if err == nil {
		return
	}
	m.drainMu.Lock()
	m.drainErr = errors.Join(m.drainErr, err)
	m.drainMu.Unlock()
}
