package actor

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"google.golang.org/protobuf/proto"
)

type Manager struct {
	registry    Registry
	pub         Publisher
	opts        Options
	loading     context.Context
	stopLoading context.CancelFunc

	mu     sync.Mutex
	actors map[Key]*instance
	bytes  int
	disk   int64
	open   int
	stop   chan struct{}
	closed bool
	wg     sync.WaitGroup
}

type instance struct {
	m       *Manager
	key     Key
	def     Definition
	inbox   chan *call
	done    chan struct{}
	calls   map[*call]int // protected by Manager.mu, through publication
	callers int           // pins the actor through post-commit effects
	bytes   int
	closed  bool
	last    time.Time
	disk    int64
	open    bool
	closing bool
	closeDB chan struct{}
}

type call struct {
	actor   *instance
	ctx     context.Context
	req     *Request
	method  Method
	expires time.Time
	claimed atomic.Bool
	result  chan result
}

type result struct {
	response *Response
	err      error
	effects  []func(context.Context) error
}

func NewManager(registry Registry, pub Publisher, opts Options) (*Manager, error) {
	opts.defaults()
	if pub == nil || opts.GroupWindow < 0 || opts.GroupWindow > 20*time.Millisecond ||
		opts.MaxActors < 1 || opts.MaxRequests < 1 || opts.MaxBytes < 1 || opts.MaxTotalBytes < 1 ||
		opts.MaxOpenDBs < 1 || opts.IdleDBClose <= 0 || opts.IdleEvict <= opts.IdleDBClose ||
		opts.DiskHigh < maxWorkingSet || opts.DiskLow < 1 || opts.DiskLow >= opts.DiskHigh ||
		opts.MaxWait <= 0 || opts.MaxPendingAge <= opts.GroupWindow || opts.ActivationTimeout <= 0 {
		return nil, errors.New("invalid actor configuration")
	}
	if opts.Dir != "" {
		if err := os.MkdirAll(opts.Dir, 0700); err != nil {
			return nil, err
		}
	}
	loading, cancel := context.WithCancel(context.Background())
	m := &Manager{registry: registry, pub: pub, opts: opts, actors: make(map[Key]*instance),
		loading: loading, stopLoading: cancel, stop: make(chan struct{})}
	m.wg.Go(m.sweep)
	return m, nil
}

func (m *Manager) Invoke(ctx context.Context, req *Request) (*Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := Key{req.GetNamespace(), req.GetActorId()}
	if _, err := store.NewActorKey(m.opts.BucketPrefix, key.Namespace, key.ID); err != nil || req.GetMethod() == "" {
		return nil, ErrInvalid
	}
	method := m.registry[key.Namespace].Methods[req.Method]
	if method.Handle == nil {
		return nil, ErrNotFound
	}
	if !method.ReadOnly && req.IdempotencyKey == "" {
		return nil, ErrInvalid
	}
	c := &call{ctx: ctx, method: method, result: make(chan result, 1), expires: time.Now().Add(m.opts.MaxWait)}
	if err := m.enqueue(key, c, req); err != nil {
		return nil, err
	}
	defer func() {
		m.mu.Lock()
		c.actor.callers--
		c.actor.last = time.Now()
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
			if r.err != nil {
				return nil, r.err
			}
			for _, effect := range r.effects {
				if err := runEffect(ctx, effect); err != nil && m.opts.OnEffectError != nil {
					m.opts.OnEffectError(key, err)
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
func (m *Manager) enqueue(key Key, c *call, req *Request) error {
	size := proto.Size(req)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrUnavailable
	}
	if size > m.opts.MaxTotalBytes-m.bytes || size > m.opts.MaxBytes {
		return ErrOverloaded
	}
	a := m.actors[key]
	if a == nil {
		if len(m.actors) >= m.opts.MaxActors {
			if victim := m.oldest(false); victim != nil {
				victim.drain()
			}
			return ErrOverloaded
		}
		a = &instance{m: m, key: key, def: m.registry[key.Namespace], done: make(chan struct{}),
			closeDB: make(chan struct{}, 1), inbox: make(chan *call, m.opts.MaxRequests), calls: make(map[*call]int)}
		if !a.claimSlot() {
			return ErrOverloaded
		}
		m.actors[key] = a
		m.wg.Add(1)
		go a.run()
	}
	if a.closed {
		return ErrUnavailable
	}
	if a.closing || (!a.open && !a.claimSlot()) {
		return ErrOverloaded
	}
	// Publication frees a mailbox slot. Effects still pin eviction but may
	// themselves call this actor, including with a single mailbox slot.
	if len(a.calls) >= m.opts.MaxRequests || size > m.opts.MaxBytes-a.bytes {
		return ErrOverloaded
	}
	c.req = proto.CloneOf(req)
	c.actor = a
	a.callers++
	m.wg.Add(1)
	a.calls[c] = size
	a.bytes += size
	m.bytes += size
	a.inbox <- c
	return nil
}

func (a *instance) reserve(c *call, n int) bool {
	a.m.mu.Lock()
	defer a.m.mu.Unlock()
	if n > a.m.opts.MaxBytes-a.bytes || n > a.m.opts.MaxTotalBytes-a.m.bytes {
		return false
	}
	if c != nil {
		a.calls[c] += n
	}
	a.bytes += n
	a.m.bytes += n
	return true
}

func (a *instance) reply(c *call, r result) {
	a.m.mu.Lock()
	a.m.bytes -= a.calls[c]
	a.bytes -= a.calls[c]
	delete(a.calls, c)
	a.last = time.Now()
	a.m.mu.Unlock()
	c.result <- r
}

// finish runs after all publication and local cleanup. A retry seeing the
// failure can immediately start a fresh activation from committed history.
func (a *instance) finish(failure error) {
	m := a.m
	m.mu.Lock()
	delete(m.actors, a.key)
	if a.open {
		m.open--
	}
	m.disk -= a.disk
	m.bytes -= a.bytes
	m.mu.Unlock()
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
	if a == nil || !a.idle() {
		m.mu.Unlock()
		return false
	}
	a.drain()
	m.mu.Unlock()
	<-a.done
	return true
}

// Close stops admission and drains accepted calls through the output gate.
func (m *Manager) Close() {
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		close(m.stop)
	}
	for _, a := range m.actors {
		a.drain()
	}
	m.mu.Unlock()
	// A long cold restore has no speculative handler commits. Preserve
	// the original drain allowance rather than blocking shutdown for hours.
	timer := time.AfterFunc(30*time.Second, m.stopLoading)
	defer timer.Stop()
	m.wg.Wait()
	m.stopLoading()
}
