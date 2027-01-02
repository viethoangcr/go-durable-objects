package durable_test

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/cluster"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// hpaStoreStats captures a snapshot of object-store operations and counts.
type hpaStoreStats struct {
	getsTotal   int64
	getsLeader  int64
	getsNode    int64
	getsRestore int64
	putsTotal   int64
	listsTotal  int64
}

func (a hpaStoreStats) sub(b hpaStoreStats) hpaStoreStats {
	return hpaStoreStats{
		getsTotal:   a.getsTotal - b.getsTotal,
		getsLeader:  a.getsLeader - b.getsLeader,
		getsNode:    a.getsNode - b.getsNode,
		getsRestore: a.getsRestore - b.getsRestore,
		putsTotal:   a.putsTotal - b.putsTotal,
		listsTotal:  a.listsTotal - b.listsTotal,
	}
}

type hpaReleaseEvent struct {
	key string
	at  time.Time
}

// latencyStore wraps *storetest.Memory with context-aware virtual delays and
// per-key-class counters so synctest simulations model realistic R2/S3 RTTs.
type latencyStore struct {
	mem             *storetest.Memory
	getDelay        time.Duration
	restoreGetDelay atomic.Int64 // nanoseconds
	putDelay        time.Duration
	listDelay       time.Duration

	getsTotal   atomic.Int64
	getsLeader  atomic.Int64
	getsNode    atomic.Int64
	getsRestore atomic.Int64
	putsTotal   atomic.Int64
	listsTotal  atomic.Int64

	releaseMu sync.Mutex
	releases  []hpaReleaseEvent
	// Optional hook invoked on leader.json release CAS (owner == zero ID).
	onRelease func(key string, at time.Time)
}

func newLatencyStore(getDelay, restoreGetDelay, putDelay, listDelay time.Duration) *latencyStore {
	s := &latencyStore{
		mem:       storetest.New(time.Now),
		getDelay:  getDelay,
		putDelay:  putDelay,
		listDelay: listDelay,
	}
	s.restoreGetDelay.Store(int64(restoreGetDelay))
	return s
}

func (s *latencyStore) snapshot() hpaStoreStats {
	return hpaStoreStats{
		getsTotal:   s.getsTotal.Load(),
		getsLeader:  s.getsLeader.Load(),
		getsNode:    s.getsNode.Load(),
		getsRestore: s.getsRestore.Load(),
		putsTotal:   s.putsTotal.Load(),
		listsTotal:  s.listsTotal.Load(),
	}
}

func (s *latencyStore) sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func isRestoreKey(key string) bool {
	return strings.Contains(key, "/snapshot/") ||
		strings.Contains(key, "/log/") ||
		strings.Contains(key, "/seg/") ||
		strings.HasSuffix(key, ".ltx") ||
		strings.HasSuffix(key, ".seg")
}

func (s *latencyStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	s.getsTotal.Add(1)
	delay := s.getDelay
	switch {
	case strings.HasSuffix(key, "/leader.json"):
		s.getsLeader.Add(1)
	case strings.HasPrefix(key, "meta/nodes/"):
		s.getsNode.Add(1)
	case isRestoreKey(key):
		s.getsRestore.Add(1)
		if rd := time.Duration(s.restoreGetDelay.Load()); rd > delay {
			delay = rd
		}
	}
	if err := s.sleep(ctx, delay); err != nil {
		return nil, "", err
	}
	return s.mem.Get(ctx, key)
}

func (s *latencyStore) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	s.putsTotal.Add(1)
	if err := s.sleep(ctx, s.putDelay); err != nil {
		return "", false, err
	}
	return s.mem.PutIfAbsent(ctx, key, body)
}

func (s *latencyStore) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	s.putsTotal.Add(1)
	if err := s.sleep(ctx, s.putDelay); err != nil {
		return "", false, err
	}
	v, ok, err := s.mem.PutIfMatch(ctx, key, body, version)
	if ok && err == nil && strings.HasSuffix(key, "/leader.json") && strings.Contains(string(body), `"owner":"00000000000000000000000000000000"`) {
		now := time.Now()
		s.releaseMu.Lock()
		s.releases = append(s.releases, hpaReleaseEvent{key: key, at: now})
		cb := s.onRelease
		s.releaseMu.Unlock()
		if cb != nil {
			cb(key, now)
		}
	}
	return v, ok, err
}

func (s *latencyStore) List(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
	s.listsTotal.Add(1)
	if err := s.sleep(ctx, s.listDelay); err != nil {
		return nil, err
	}
	return s.mem.List(ctx, prefix)
}

func (s *latencyStore) PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	s.putsTotal.Add(1)
	if err := s.sleep(ctx, s.putDelay); err != nil {
		return false, err
	}
	return s.mem.PutSnapshot(ctx, key, body, size)
}

func (s *latencyStore) DeleteImmutable(ctx context.Context, key string) error {
	return s.mem.DeleteImmutable(ctx, key)
}

func (s *latencyStore) Walk(ctx context.Context, prefix string, visit func(store.ObjectMeta) error) error {
	if err := s.sleep(ctx, s.listDelay); err != nil {
		return err
	}
	return s.mem.Walk(ctx, prefix, visit)
}

func (s *latencyStore) releaseEventsSince(since time.Time) []hpaReleaseEvent {
	s.releaseMu.Lock()
	defer s.releaseMu.Unlock()
	var out []hpaReleaseEvent
	for _, ev := range s.releases {
		if !ev.at.Before(since) {
			out = append(out, ev)
		}
	}
	return out
}

// inMemTransportStream implements grpc.ServerTransportStream so router trailers
// (x-node-draining, overloaded) are faithfully forwarded to the caller.
type inMemTransportStream struct {
	method  string
	mu      sync.Mutex
	header  metadata.MD
	trailer metadata.MD
}

func (s *inMemTransportStream) Method() string { return s.method }

func (s *inMemTransportStream) SetHeader(md metadata.MD) error {
	s.mu.Lock()
	s.header = metadata.Join(s.header, md)
	s.mu.Unlock()
	return nil
}

func (s *inMemTransportStream) SendHeader(md metadata.MD) error { return s.SetHeader(md) }

func (s *inMemTransportStream) SetTrailer(md metadata.MD) error {
	s.mu.Lock()
	s.trailer = metadata.Join(s.trailer, md)
	s.mu.Unlock()
	return nil
}

func (s *inMemTransportStream) copyTrailers(opts []grpc.CallOption) {
	s.mu.Lock()
	tr := s.trailer.Copy()
	s.mu.Unlock()
	if len(tr) == 0 {
		return
	}
	for _, opt := range opts {
		if tOpt, ok := opt.(grpc.TrailerCallOption); ok && tOpt.TrailerAddr != nil {
			*tOpt.TrailerAddr = tr
		}
	}
}

type hpaPod struct {
	name   string
	addr   string
	pub    *durable.Publisher
	mgr    *actor.Manager
	router *cluster.Router

	ready       atomic.Bool
	localTurns  atomic.Int64
	ingressReqs atomic.Int64

	rpcMu      sync.RWMutex
	dead       bool
	killCtx    context.Context
	killCancel context.CancelFunc
	inFlight   sync.WaitGroup
}

func (p *hpaPod) beginRPC(ctx context.Context) (context.Context, func(), error) {
	p.rpcMu.RLock()
	if p.dead {
		p.rpcMu.RUnlock()
		return nil, nil, status.Error(codes.Unavailable, "pod terminated")
	}
	p.inFlight.Add(1)
	killCtx := p.killCtx
	p.rpcMu.RUnlock()

	callCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(killCtx, cancel)
	release := func() {
		stop()
		cancel()
		p.inFlight.Done()
	}
	return callCtx, release, nil
}

func (p *hpaPod) markDeadAndWait() {
	p.rpcMu.Lock()
	if p.dead {
		p.rpcMu.Unlock()
		return
	}
	p.dead = true
	p.killCancel()
	p.rpcMu.Unlock()
	p.inFlight.Wait()
}

type hpaNetStats struct {
	forwards        int64
	forwardErrs     int64
	handoffs        int64
	handoffOK       int64
	handoffTimeouts int64
	handoffErrs     int64
}

func (a hpaNetStats) sub(b hpaNetStats) hpaNetStats {
	return hpaNetStats{
		forwards:        a.forwards - b.forwards,
		forwardErrs:     a.forwardErrs - b.forwardErrs,
		handoffs:        a.handoffs - b.handoffs,
		handoffOK:       a.handoffOK - b.handoffOK,
		handoffTimeouts: a.handoffTimeouts - b.handoffTimeouts,
		handoffErrs:     a.handoffErrs - b.handoffErrs,
	}
}

type hpaNetwork struct {
	mu       sync.RWMutex
	pods     map[string]*hpaPod
	rtt      time.Duration
	jitterMu sync.Mutex
	random   *rand.Rand

	forwards        atomic.Int64
	forwardErrs     atomic.Int64
	handoffs        atomic.Int64
	handoffOK       atomic.Int64
	handoffTimeouts atomic.Int64
	handoffErrs     atomic.Int64
}

func (n *hpaNetwork) snapshot() hpaNetStats {
	return hpaNetStats{
		forwards:        n.forwards.Load(),
		forwardErrs:     n.forwardErrs.Load(),
		handoffs:        n.handoffs.Load(),
		handoffOK:       n.handoffOK.Load(),
		handoffTimeouts: n.handoffTimeouts.Load(),
		handoffErrs:     n.handoffErrs.Load(),
	}
}

func (n *hpaNetwork) register(p *hpaPod) {
	n.mu.Lock()
	n.pods[p.addr] = p
	n.mu.Unlock()
}

func (n *hpaNetwork) lookup(addr string) *hpaPod {
	n.mu.RLock()
	p := n.pods[addr]
	n.mu.RUnlock()
	return p
}

func (n *hpaNetwork) borrow(peer durable.Peer) (pb.InternalActorServiceClient, func(), error) {
	p := n.lookup(peer.Address)
	return hpaLink{net: n, dest: p}, func() {}, nil
}

type hpaLink struct {
	pb.InternalActorServiceClient
	net  *hpaNetwork
	dest *hpaPod
}

func (l hpaLink) sleepRTT(ctx context.Context) error {
	if l.net.rtt <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(l.net.rtt)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (l hpaLink) ForwardInvoke(ctx context.Context, req *actor.Request, opts ...grpc.CallOption) (*actor.Response, error) {
	l.net.forwards.Add(1)
	if l.dest == nil {
		l.net.forwardErrs.Add(1)
		return nil, status.Error(codes.Unavailable, "pod not found")
	}
	connected(opts)
	if err := l.sleepRTT(ctx); err != nil {
		l.net.forwardErrs.Add(1)
		return nil, status.FromContextError(err).Err()
	}
	callCtx, release, err := l.dest.beginRPC(ctx)
	if err != nil {
		l.net.forwardErrs.Add(1)
		return nil, err
	}
	defer release()

	md, _ := metadata.FromOutgoingContext(ctx)
	sts := &inMemTransportStream{method: "/actor.v1.InternalActorService/ForwardInvoke"}
	serverCtx := grpc.NewContextWithServerTransportStream(metadata.NewIncomingContext(callCtx, md), sts)
	res, err := l.dest.router.ForwardInvoke(serverCtx, req)
	sts.copyTrailers(opts)
	if err != nil {
		l.net.forwardErrs.Add(1)
	}
	return res, err
}

func (l hpaLink) Handoff(ctx context.Context, req *pb.HandoffRequest, opts ...grpc.CallOption) (*actor.Response, error) {
	l.net.handoffs.Add(1)
	if l.dest == nil {
		l.net.handoffErrs.Add(1)
		return nil, status.Error(codes.Unavailable, "pod not found")
	}
	if err := l.sleepRTT(ctx); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			l.net.handoffTimeouts.Add(1)
		} else {
			l.net.handoffErrs.Add(1)
		}
		return nil, status.FromContextError(err).Err()
	}
	callCtx, release, err := l.dest.beginRPC(ctx)
	if err != nil {
		l.net.handoffErrs.Add(1)
		return nil, err
	}
	defer release()

	md, _ := metadata.FromOutgoingContext(ctx)
	sts := &inMemTransportStream{method: "/actor.v1.InternalActorService/Handoff"}
	serverCtx := grpc.NewContextWithServerTransportStream(metadata.NewIncomingContext(callCtx, md), sts)
	res, err := l.dest.router.Handoff(serverCtx, req)
	sts.copyTrailers(opts)
	switch {
	case err == nil:
		l.net.handoffOK.Add(1)
	case status.Code(err) == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded):
		l.net.handoffTimeouts.Add(1)
	default:
		l.net.handoffErrs.Add(1)
	}
	return res, err
}

func (l hpaLink) TriggerAlarm(ctx context.Context, req *pb.AlarmRequest, opts ...grpc.CallOption) (*actor.Response, error) {
	if l.dest == nil {
		return nil, status.Error(codes.Unavailable, "pod not found")
	}
	if err := l.sleepRTT(ctx); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	callCtx, release, err := l.dest.beginRPC(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	md, _ := metadata.FromOutgoingContext(ctx)
	sts := &inMemTransportStream{method: "/actor.v1.InternalActorService/TriggerAlarm"}
	serverCtx := grpc.NewContextWithServerTransportStream(metadata.NewIncomingContext(callCtx, md), sts)
	res, err := l.dest.router.TriggerAlarm(serverCtx, req)
	sts.copyTrailers(opts)
	return res, err
}

func (l hpaLink) NotifyAlarmShard(ctx context.Context, req *pb.AlarmShardNotice, _ ...grpc.CallOption) (*actor.Response, error) {
	if l.dest == nil {
		return nil, status.Error(codes.Unavailable, "pod not found")
	}
	if err := l.sleepRTT(ctx); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	callCtx, release, err := l.dest.beginRPC(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return l.dest.router.NotifyAlarmShard(callCtx, req)
}

type hpaConfig struct {
	ttl            time.Duration
	idleDBClose    time.Duration
	idleEvict      time.Duration
	evictionPolicy string
	diskHigh       int64
	diskLow        int64
	maxOpenDBs     int
	maxActors      int

	getDelay        time.Duration
	restoreGetDelay time.Duration
	putDelay        time.Duration
	listDelay       time.Duration
	peerRTT         time.Duration
}

func defaultHPAConfig() hpaConfig {
	return hpaConfig{
		ttl:             15 * time.Second,
		idleDBClose:     15 * time.Second,
		idleEvict:       30 * time.Second,
		evictionPolicy:  "adaptive",
		diskHigh:        7 << 30,
		diskLow:         5 << 30,
		maxOpenDBs:      256,
		maxActors:       256,
		getDelay:        12 * time.Millisecond,
		restoreGetDelay: 12 * time.Millisecond,
		putDelay:        25 * time.Millisecond,
		listDelay:       20 * time.Millisecond,
		peerRTT:         2 * time.Millisecond,
	}
}

type hpaPhaseMetrics struct {
	total         int64
	ok            int64
	errUnavail    int64
	errOverloaded int64
	errOther      int64
	latencies     []time.Duration
	mu            sync.Mutex
}

func (m *hpaPhaseMetrics) record(lat time.Duration, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.total++
	switch {
	case err == nil:
		m.ok++
		m.latencies = append(m.latencies, lat)
	case errors.Is(err, actor.ErrOverloaded):
		m.errOverloaded++
	case errors.Is(err, actor.ErrUnavailable):
		m.errUnavail++
	default:
		m.errOther++
	}
}

func (m *hpaPhaseMetrics) percentiles() (p50, p95, p99 time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.latencies) == 0 {
		return 0, 0, 0
	}
	cp := slices.Clone(m.latencies)
	slices.SortFunc(cp, cmp.Compare)
	pick := func(p float64) time.Duration {
		idx := min(int(float64(len(cp)-1)*p), len(cp)-1)
		return cp[idx]
	}
	return pick(0.50), pick(0.95), pick(0.99)
}

func (m *hpaPhaseMetrics) summary() string {
	p50, p95, p99 := m.percentiles()
	m.mu.Lock()
	defer m.mu.Unlock()
	return fmt.Sprintf("total=%d ok=%d 503=%d 429=%d other=%d p50=%v p95=%v p99=%v",
		m.total, m.ok, m.errUnavail, m.errOverloaded, m.errOther, p50, p95, p99)
}

func (m *hpaPhaseMetrics) counts() (ok, unavail int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ok, m.errUnavail
}

type hpaCluster struct {
	t      *testing.T
	cfg    hpaConfig
	store  *latencyStore
	net    *hpaNetwork
	random *rand.Rand

	mu     sync.Mutex
	pods   []*hpaPod
	lbIdx  atomic.Uint64
	seq    atomic.Uint64
	ledger map[string]int64
}

func newHPACluster(t *testing.T, seed uint64, cfg hpaConfig) *hpaCluster {
	t.Helper()
	st := newLatencyStore(cfg.getDelay, cfg.restoreGetDelay, cfg.putDelay, cfg.listDelay)
	net := &hpaNetwork{
		pods:   make(map[string]*hpaPod),
		rtt:    cfg.peerRTT,
		random: rand.New(rand.NewPCG(seed, 42)),
	}
	return &hpaCluster{
		t:      t,
		cfg:    cfg,
		store:  st,
		net:    net,
		random: rand.New(rand.NewPCG(seed, 99)),
		ledger: make(map[string]int64),
	}
}

func (c *hpaCluster) addPod(ctx context.Context, name string) *hpaPod {
	c.t.Helper()
	addr := name + ":7000"
	pub, err := durable.StartTestPeer(ctx, c.store, c.store, "v1/", c.cfg.ttl, durable.Peer{Address: addr, MaxSchema: 1})
	if err != nil {
		c.t.Fatalf("StartTestPeer %s: %v", name, err)
	}
	killCtx, killCancel := context.WithCancel(context.Background())
	pod := &hpaPod{
		name:       name,
		addr:       addr,
		pub:        pub,
		killCtx:    killCtx,
		killCancel: killCancel,
	}
	pod.ready.Store(true)

	reg := actor.Registry{
		"counter": {
			Migrations: []string{"CREATE TABLE IF NOT EXISTS counter(id INTEGER PRIMARY KEY, n INTEGER NOT NULL); INSERT OR IGNORE INTO counter VALUES(1, 0)"},
			Methods: map[string]actor.Method{
				"inc": {
					Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
						pod.localTurns.Add(1)
						var n int64
						err := turn.SQL.QueryRowContext(ctx, "UPDATE counter SET n = n + 1 WHERE id = 1 RETURNING n").Scan(&n)
						if err != nil {
							return nil, err
						}
						var buf [8]byte
						binary.BigEndian.PutUint64(buf[:], uint64(n))
						return &actor.Response{Payload: buf[:]}, nil
					},
				},
				"get": {
					ReadOnly: true,
					Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
						pod.localTurns.Add(1)
						var n int64
						err := turn.SQL.QueryRowContext(ctx, "SELECT n FROM counter WHERE id = 1").Scan(&n)
						if err != nil {
							return nil, err
						}
						var buf [8]byte
						binary.BigEndian.PutUint64(buf[:], uint64(n))
						return &actor.Response{Payload: buf[:]}, nil
					},
				},
			},
		},
	}

	cache := actor.CacheOptions{
		IdleDBClose: c.cfg.idleDBClose,
		IdleEvict:   c.cfg.idleEvict,
		DiskHigh:    c.cfg.diskHigh,
		DiskLow:     c.cfg.diskLow,
		MaxOpenDBs:  c.cfg.maxOpenDBs,
		MaxActors:   c.cfg.maxActors,
	}
	opts := actor.Options{
		Dir:         c.t.TempDir(),
		GroupWindow: 2 * time.Millisecond,
		Cache:       cache,
		Eviction:    actor.EvictionConfig{Policy: c.cfg.evictionPolicy},
	}
	mgr, err := actor.NewManager(reg, pub, opts)
	if err != nil {
		pub.Close()
		c.t.Fatalf("NewManager %s: %v", name, err)
	}
	router, err := cluster.New(ctx, pub.Cluster(seal.Token{}), mgr, reg, insecure.NewCredentials(), c.cfg.ttl, nil)
	if err != nil {
		mgr.Close()
		pub.Close()
		c.t.Fatalf("cluster.New %s: %v", name, err)
	}
	router.Borrow = c.net.borrow
	router.Jitter = func(d time.Duration) time.Duration {
		c.net.jitterMu.Lock()
		defer c.net.jitterMu.Unlock()
		return time.Duration(c.net.random.Int64N(max(int64(d), 1)))
	}
	pod.mgr = mgr
	pod.router = router
	c.net.register(pod)

	c.mu.Lock()
	c.pods = append(c.pods, pod)
	c.mu.Unlock()
	return pod
}

func (c *hpaCluster) readyPods() []*hpaPod {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*hpaPod
	for _, p := range c.pods {
		if p.ready.Load() {
			out = append(out, p)
		}
	}
	return out
}

func (c *hpaCluster) pickReadyPod() *hpaPod {
	ready := c.readyPods()
	if len(ready) == 0 {
		return nil
	}
	idx := c.lbIdx.Add(1) - 1
	return ready[idx%uint64(len(ready))]
}

func (c *hpaCluster) invokeRaw(ctx context.Context, pod *hpaPod, actorID, method, idemKey string) (int64, time.Duration, error) {
	if pod == nil {
		return 0, 0, actor.ErrUnavailable
	}
	pod.ingressReqs.Add(1)
	start := time.Now()
	resp, err := pod.router.Invoke(ctx, &actor.Request{
		Namespace:      "counter",
		ActorId:        actorID,
		Method:         method,
		IdempotencyKey: idemKey,
	})
	lat := time.Since(start)
	if err != nil {
		return 0, lat, err
	}
	return int64(binary.BigEndian.Uint64(resp.Payload)), lat, nil
}

// incWithKey sends an increment with a caller-owned idempotency key and
// retries transient failures using the exact same key (preserving ledger integrity).
// Note: ledger tracks confirmed unique mutations only once.
func (c *hpaCluster) incWithKey(ctx context.Context, actorID, idemKey string, metrics *hpaPhaseMetrics) (int64, error) {
	val, lat, err := c.invokeRaw(ctx, c.pickReadyPod(), actorID, "inc", idemKey)
	if metrics != nil {
		metrics.record(lat, err)
	}
	return val, err
}

// incSettled replays a failed increment with the same key until its outcome is
// known, so the caller can expect exactly one increment. Metrics record only
// the first attempt. The static policy can reject restores as overloaded for
// several seconds, so it replays for up to 30s of simulated time.
func (c *hpaCluster) incSettled(ctx context.Context, actorID, idemKey string, metrics *hpaPhaseMetrics) (replays int64, err error) {
	_, err = c.incWithKey(ctx, actorID, idemKey, metrics)
	for err != nil && replays < 60 {
		replays++
		time.Sleep(500 * time.Millisecond)
		_, _, err = c.invokeRaw(ctx, c.pickReadyPod(), actorID, "inc", idemKey)
	}
	return replays, err
}

// verifyLedger checks every actor's committed counter matches the external ledger.
// Any ambiguous failure on an in-flight key is NOT recorded unless confirmed;
// callers using incRetry track exact expected counts per actor.
func (c *hpaCluster) verifyExactCounts(ctx context.Context, expected map[string]int64) {
	c.t.Helper()
	pod := c.pickReadyPod()
	if pod == nil {
		c.t.Fatal("no ready pod to verify counts")
	}
	for actorID, want := range expected {
		var got int64
		var err error
		for attempt := range 5 {
			got, _, err = c.invokeRaw(ctx, pod, actorID, "get", "")
			if err == nil {
				break
			}
			time.Sleep(time.Duration(200*(attempt+1)) * time.Millisecond)
		}
		if err != nil {
			c.t.Fatalf("verify get %s failed: %v", actorID, err)
		}
		if got != want {
			c.t.Fatalf("ledger mismatch for %s: got=%d want=%d", actorID, got, want)
		}
	}
}

// gracefulDrainPod replicates the shutdown sequence in godo.App.shutdown.
func (c *hpaCluster) gracefulDrainPod(pod *hpaPod, endpointDelay, streamStagger time.Duration) error {
	// 1. /ready returns 503 -> removed from K8s Service LB.
	pod.ready.Store(false)
	cordonCtx, stopCordon := context.WithTimeout(context.Background(), 3*time.Second)
	pod.router.Cordon(cordonCtx)
	stopCordon()
	// 2. Allow endpoint removal to propagate while continuing to serve peers.
	if endpointDelay > 0 {
		time.Sleep(endpointDelay)
	}
	// 3. Stagger stream disconnects and public shutdown.
	drainCtx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	pod.mgr.DrainStreams(drainCtx, streamStagger)
	// 4. Announce drain and release/handoff actors hottest-first (32 workers).
	handoffCtx, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	drainErr := pod.router.Drain(handoffCtx)
	if err := pod.pub.Cluster(seal.Token{}).AnnounceDrain(handoffCtx, true); err != nil {
		c.t.Logf("pod %s announce drain: %v", pod.name, err)
	}
	// 5. Terminate pod process.
	pod.markDeadAndWait()
	pod.router.Close()
	pod.mgr.Close()
	pod.pub.Close()
	return drainErr
}

// sigkillPod abruptly terminates a pod with no drain or actor release.
func (c *hpaCluster) sigkillPod(pod *hpaPod) {
	pod.ready.Store(false)
	pod.markDeadAndWait()
	pod.router.Close()
	// Fence the publisher before local cleanup so no actor can release its claim.
	pod.pub.Close()
	pod.mgr.Close()
}

func (c *hpaCluster) closeAll() {
	c.mu.Lock()
	pods := slices.Clone(c.pods)
	c.mu.Unlock()
	for _, p := range pods {
		p.ready.Store(false)
		p.markDeadAndWait()
		p.router.Close()
		p.mgr.Close()
		p.pub.Close()
	}
}

func (c *hpaCluster) ownerName(id durable.NodeID) string {
	if id == (durable.NodeID{}) {
		return "unowned"
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.pods {
		if p.pub.Self().Node == id {
			return p.name
		}
	}
	return "unknown-" + id.String()[:8]
}

func (c *hpaCluster) ownershipDist(ctx context.Context, actorIDs []string) (map[string]int, map[string]uint64) {
	c.t.Helper()
	ready := c.readyPods()
	if len(ready) == 0 {
		c.t.Fatal("no ready pods")
	}
	dist := make(map[string]int)
	epochs := make(map[string]uint64)
	for _, id := range actorIDs {
		owner, epoch, _, err := ready[0].pub.Cluster(seal.Token{}).Owner(ctx, actor.Key{Namespace: "counter", ID: id})
		if err != nil {
			c.t.Fatalf("Owner(%s): %v", id, err)
		}
		dist[c.ownerName(owner)]++
		epochs[id] = epoch
	}
	return dist, epochs
}

func (c *hpaCluster) alarmAndGCDist() (alarmDist map[string]int, gcOwner string) {
	alarmDist = make(map[string]int)
	for _, p := range c.readyPods() {
		for shard := range 16 {
			if p.router.OwnsAlarmShard(shard) {
				alarmDist[p.name]++
			}
		}
		if p.router.OwnsGC() {
			gcOwner = p.name
		}
	}
	return alarmDist, gcOwner
}

func (c *hpaCluster) podCounters() (ingress, turns map[string]int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ingress = make(map[string]int64, len(c.pods))
	turns = make(map[string]int64, len(c.pods))
	for _, p := range c.pods {
		ingress[p.name] = p.ingressReqs.Load()
		turns[p.name] = p.localTurns.Load()
	}
	return ingress, turns
}

func (c *hpaCluster) resetPodCounters() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.pods {
		p.ingressReqs.Store(0)
		p.localTurns.Store(0)
	}
}

func actorList(prefix string, n int) []string {
	out := make([]string, n)
	for i := range n {
		out[i] = fmt.Sprintf("%s-%02d", prefix, i)
	}
	return out
}

func formatDist(m map[string]int) string {
	keys := slices.Sorted(func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	})
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%d", k, m[k])
	}
	return strings.Join(parts, " ")
}

func formatCounters(m map[string]int64) string {
	keys := slices.Sorted(func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	})
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%d", k, m[k])
	}
	return strings.Join(parts, " ")
}

func runTrafficWaves(ctx context.Context, c *hpaCluster, actorIDs []string, waves int, interval time.Duration, metrics *hpaPhaseMetrics, expected map[string]int64, mu *sync.Mutex) {
	var wg sync.WaitGroup
	for w := range waves {
		for _, id := range actorIDs {
			wg.Add(1)
			go func(actorID string, wave int) {
				defer wg.Done()
				key := fmt.Sprintf("%s-w%d-%d", actorID, wave, c.seq.Add(1))
				_, err := c.incWithKey(ctx, actorID, key, metrics)
				if err == nil && expected != nil {
					mu.Lock()
					expected[actorID]++
					mu.Unlock()
				}
			}(id, w)
		}
		wg.Wait()
		if w+1 < waves && interval > 0 {
			time.Sleep(interval)
		}
	}
}

func TestHPASimulation(t *testing.T) {
	t.Run("S1_ScaleUp_SteadyHotActors_2to5", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			defer durable.IsolateTestZstd()()
			ctx := t.Context()
			cfg := defaultHPAConfig()
			c := newHPACluster(t, 101, cfg)
			defer func() {
				c.closeAll()
				synctest.Wait()
			}()

			c.addPod(ctx, "pod-0")
			c.addPod(ctx, "pod-1")
			time.Sleep(3 * time.Second)

			actors := actorList("hot", 40)
			expected := make(map[string]int64)
			var mu sync.Mutex

			// Warm up all 40 actors across pod-0 and pod-1.
			runTrafficWaves(ctx, c, actors, 1, 0, nil, expected, &mu)
			time.Sleep(3 * time.Second) // let initial discovery & idle acks settle

			// Phase A: Baseline (2 pods, steady traffic for ~12s).
			c.resetPodCounters()
			stA0, netA0 := c.store.snapshot(), c.net.snapshot()
			var mA hpaPhaseMetrics
			runTrafficWaves(ctx, c, actors, 6, 2*time.Second, &mA, expected, &mu)
			stA, netA := c.store.snapshot().sub(stA0), c.net.snapshot().sub(netA0)
			ingA, turnA := c.podCounters()
			distA, _ := c.ownershipDist(ctx, actors)

			// HPA Scale-Up: 2 -> 5 pods.
			c.addPod(ctx, "pod-2")
			c.addPod(ctx, "pod-3")
			c.addPod(ctx, "pod-4")
			time.Sleep(3 * time.Second) // TTL/6 = 2.5s discovery round

			// Phase B: Post Scale-Up (5 pods, same 40 hot actors, ~18s).
			c.resetPodCounters()
			stB0, netB0 := c.store.snapshot(), c.net.snapshot()
			var mB hpaPhaseMetrics
			runTrafficWaves(ctx, c, actors, 9, 2*time.Second, &mB, expected, &mu)
			stB, netB := c.store.snapshot().sub(stB0), c.net.snapshot().sub(netB0)
			ingB, turnB := c.podCounters()
			distB, _ := c.ownershipDist(ctx, actors)

			fwdPctA := 100.0 * float64(netA.forwards) / float64(max(mA.total, 1))
			fwdPctB := 100.0 * float64(netB.forwards) / float64(max(mB.total, 1))
			newPodTurns := turnB["pod-2"] + turnB["pod-3"] + turnB["pod-4"]
			newPodIngress := ingB["pod-2"] + ingB["pod-3"] + ingB["pod-4"]
			newPodOwned := distB["pod-2"] + distB["pod-3"] + distB["pod-4"]

			t.Logf("[S1 Phase A - 2 pods] %s | fwd=%.1f%% (%d/%d) | leaderGET=%d totalGET=%d PUT=%d LIST=%d",
				mA.summary(), fwdPctA, netA.forwards, mA.total, stA.getsLeader, stA.getsTotal, stA.putsTotal, stA.listsTotal)
			t.Logf("[S1 Phase A dist] owners: %s | ingress: %s | localTurns: %s", formatDist(distA), formatCounters(ingA), formatCounters(turnA))
			t.Logf("[S1 Phase B - 5 pods] %s | fwd=%.1f%% (%d/%d) | leaderGET=%d totalGET=%d PUT=%d LIST=%d",
				mB.summary(), fwdPctB, netB.forwards, mB.total, stB.getsLeader, stB.getsTotal, stB.putsTotal, stB.listsTotal)
			t.Logf("[S1 Phase B dist] owners: %s | ingress: %s | localTurns: %s", formatDist(distB), formatCounters(ingB), formatCounters(turnB))

			if newPodOwned != 0 {
				t.Fatalf("expected 0 hot actors migrated to new pods, got %d (%s)", newPodOwned, formatDist(distB))
			}
			if newPodTurns != 0 {
				t.Fatalf("expected 0 local SQLite turns on new pods, got %d", newPodTurns)
			}
			if newPodIngress == 0 {
				t.Fatal("expected new pods to handle ingress proxy traffic")
			}
			if fwdPctB <= fwdPctA {
				t.Fatalf("expected forwarding rate to increase after scale-up: A=%.1f%% B=%.1f%%", fwdPctA, fwdPctB)
			}
			if mA.errUnavail+mA.errOverloaded+mA.errOther+mB.errUnavail+mB.errOverloaded+mB.errOther != 0 {
				t.Fatalf("unexpected errors: A=%s B=%s", mA.summary(), mB.summary())
			}
			c.verifyExactCounts(ctx, expected)
			time.Sleep(3 * time.Second)
		})
	})

	t.Run("S2_ScaleUp_ViralNewActors_3to6", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			defer durable.IsolateTestZstd()()
			ctx := t.Context()
			cfg := defaultHPAConfig()
			c := newHPACluster(t, 202, cfg)
			defer func() {
				c.closeAll()
				synctest.Wait()
			}()

			c.addPod(ctx, "pod-0")
			c.addPod(ctx, "pod-1")
			c.addPod(ctx, "pod-2")
			time.Sleep(3 * time.Second)

			existing := actorList("existing", 30)
			viral := actorList("viral", 90)
			expected := make(map[string]int64)
			var mu sync.Mutex

			runTrafficWaves(ctx, c, existing, 2, time.Second, nil, expected, &mu)
			alarmBefore, gcBefore := c.alarmAndGCDist()
			distExistingBefore, _ := c.ownershipDist(ctx, existing)

			// HPA Scale-Up: 3 -> 6 pods.
			c.addPod(ctx, "pod-3")
			c.addPod(ctx, "pod-4")
			c.addPod(ctx, "pod-5")
			time.Sleep(3 * time.Second) // discovery TTL/6 = 2.5s

			alarmAfter, gcAfter := c.alarmAndGCDist()
			allActors := append(slices.Clone(existing), viral...)
			var m hpaPhaseMetrics
			st0, net0 := c.store.snapshot(), c.net.snapshot()
			runTrafficWaves(ctx, c, allActors, 3, time.Second, &m, expected, &mu)
			st, net := c.store.snapshot().sub(st0), c.net.snapshot().sub(net0)

			distExistingAfter, _ := c.ownershipDist(ctx, existing)
			distViral, _ := c.ownershipDist(ctx, viral)

			existingOnNew := distExistingAfter["pod-3"] + distExistingAfter["pod-4"] + distExistingAfter["pod-5"]
			viralOnNew := distViral["pod-3"] + distViral["pod-4"] + distViral["pod-5"]
			alarmOnNew := alarmAfter["pod-3"] + alarmAfter["pod-4"] + alarmAfter["pod-5"]

			t.Logf("[S2 3->6] %s | fwd=%d leaderGET=%d restoreGET=%d PUT=%d LIST=%d",
				m.summary(), net.forwards, st.getsLeader, st.getsRestore, st.putsTotal, st.listsTotal)
			t.Logf("[S2 existing before] %s", formatDist(distExistingBefore))
			t.Logf("[S2 existing after]  %s (on new pods: %d/30)", formatDist(distExistingAfter), existingOnNew)
			t.Logf("[S2 viral new]       %s (on new pods: %d/90)", formatDist(distViral), viralOnNew)
			t.Logf("[S2 alarms before]   %s (gc=%s)", formatDist(alarmBefore), gcBefore)
			t.Logf("[S2 alarms after]    %s (gc=%s, on new pods: %d/16)", formatDist(alarmAfter), gcAfter, alarmOnNew)

			if existingOnNew != 0 {
				t.Fatalf("expected existing hot actors pinned on pod-0..2, got %d on new pods", existingOnNew)
			}
			if viralOnNew < 25 || viralOnNew > 65 {
				t.Fatalf("expected viral actors distributed across 6 pods, got %d/90 on new pods (%s)", viralOnNew, formatDist(distViral))
			}
			if alarmOnNew == 0 {
				t.Fatalf("expected alarm shards to rebalance onto new pods, got %s", formatDist(alarmAfter))
			}
			if m.errUnavail+m.errOverloaded+m.errOther != 0 {
				t.Fatalf("unexpected errors: %s", m.summary())
			}
			c.verifyExactCounts(ctx, expected)
			time.Sleep(3 * time.Second)
		})
	})

	t.Run("S3_ScaleUp_BurstyIdleEvict_2to5", func(t *testing.T) {
		for _, policy := range []string{"static", "adaptive"} {
			t.Run(policy, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					defer durable.IsolateTestZstd()()
					ctx := t.Context()
					cfg := defaultHPAConfig()
					cfg.evictionPolicy = policy
					cfg.idleDBClose = 6 * time.Second
					cfg.idleEvict = 12 * time.Second
					c := newHPACluster(t, 303, cfg)
					defer func() {
						c.closeAll()
						synctest.Wait()
					}()

					c.addPod(ctx, "pod-0")
					c.addPod(ctx, "pod-1")
					time.Sleep(3 * time.Second)

					actors := actorList("cohort", 40)
					expected := make(map[string]int64)
					var mu sync.Mutex

					// Warm up in small batches of 6 (<=3 per pod) so static (2 GiB/7 GiB DiskHigh) warms all 40 actors cleanly.
					for i := 0; i < len(actors); i += 6 {
						batch := actors[i:min(i+6, len(actors))]
						runTrafficWaves(ctx, c, batch, 1, 0, nil, expected, &mu)
					}
					for _, id := range actors {
						if _, ok := expected[id]; !ok {
							runTrafficWaves(ctx, c, []string{id}, 1, 0, nil, expected, &mu)
						}
					}
					distBefore, epochsBefore := c.ownershipDist(ctx, actors)

					// HPA Scale-Up: 2 -> 5 pods.
					c.addPod(ctx, "pod-2")
					c.addPod(ctx, "pod-3")
					c.addPod(ctx, "pod-4")
					time.Sleep(3 * time.Second)

					distDuring, _ := c.ownershipDist(ctx, actors)
					onNewBeforeEvict := distDuring["pod-2"] + distDuring["pod-3"] + distDuring["pod-4"]

					// Wait past IdleEvict (12s) + sweep tick (1s).
					time.Sleep(14 * time.Second)
					distIdle, _ := c.ownershipDist(ctx, actors)

					var m hpaPhaseMetrics
					st0 := c.store.snapshot()
					// Send wave in batches of 15 (3 per pod across 5 pods) to stay within static restore budget.
					for i := 0; i < len(actors); i += 15 {
						batch := actors[i:min(i+15, len(actors))]
						runTrafficWaves(ctx, c, batch, 1, 0, &m, expected, &mu)
					}
					// Retry any 429s sequentially so post-wave measures final rebalanced ownership across all 40 actors.
					var waveRetries int
					for _, id := range actors {
						owner, _, _, err := c.readyPods()[0].pub.Cluster(seal.Token{}).Owner(ctx, actor.Key{Namespace: "counter", ID: id})
						if err == nil && owner == (durable.NodeID{}) {
							waveRetries++
							runTrafficWaves(ctx, c, []string{id}, 1, 0, nil, expected, &mu)
						}
					}
					st := c.store.snapshot().sub(st0)
					distAfter, epochsAfter := c.ownershipDist(ctx, actors)

					onNewAfterEvict := distAfter["pod-2"] + distAfter["pod-3"] + distAfter["pod-4"]
					epochBumps := 0
					for _, id := range actors {
						if epochsAfter[id] > epochsBefore[id] {
							epochBumps++
						}
					}

					t.Logf("[S3 %s 2->5 idle] %s | waveRetries=%d | leaderGET=%d restoreGET=%d PUT=%d",
						policy, m.summary(), waveRetries, st.getsLeader, st.getsRestore, st.putsTotal)
					t.Logf("[S3 %s before]     %s", policy, formatDist(distBefore))
					t.Logf("[S3 %s pre-evict]  %s (on new=%d/40)", policy, formatDist(distDuring), onNewBeforeEvict)
					t.Logf("[S3 %s post-idle]  %s", policy, formatDist(distIdle))
					t.Logf("[S3 %s post-wave]  %s (on new=%d/40, epochBumps=%d/40)", policy, formatDist(distAfter), onNewAfterEvict, epochBumps)

					if onNewBeforeEvict != 0 {
						t.Fatalf("expected 0 actors on new pods before idle eviction, got %d", onNewBeforeEvict)
					}
					if policy == "static" {
						if onNewAfterEvict < 12 || onNewAfterEvict > 35 {
							t.Fatalf("expected rebalanced actors on new pods under static IdleEvict, got %d/40 (%s)", onNewAfterEvict, formatDist(distAfter))
						}
						if epochBumps != len(actors) {
							t.Fatalf("expected all %d actors to advance epoch after evict+reclaim, got %d", len(actors), epochBumps)
						}
					} else {
						// Under adaptive eviction, abundantEvictAge=60m overrides shorter IdleEvict when not under pressure.
						if onNewAfterEvict != 0 {
							t.Fatalf("expected adaptive abundant sweep to retain idle actors (60m floor), got %d/40 on new pods", onNewAfterEvict)
						}
						if m.errUnavail+m.errOverloaded+m.errOther != 0 {
							t.Fatalf("unexpected errors: %s", m.summary())
						}
					}
					if m.errUnavail+m.errOther != 0 {
						t.Fatalf("unexpected non-429 errors: %s", m.summary())
					}
					c.verifyExactCounts(ctx, expected)
					time.Sleep(3 * time.Second)
				})
			})
		}
	})

	t.Run("S4_ScaleDown_UnderLoad_Staggered_5to3", func(t *testing.T) {
		t.Run("4a_LightPodFirst", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defer durable.IsolateTestZstd()()
				ctx := t.Context()
				cfg := defaultHPAConfig()
				c := newHPACluster(t, 401, cfg)
				defer func() {
					c.closeAll()
					synctest.Wait()
				}()

				c.addPod(ctx, "pod-0")
				c.addPod(ctx, "pod-1")
				time.Sleep(3 * time.Second)
				actors := actorList("hot", 40)
				expected := make(map[string]int64)
				var mu sync.Mutex
				runTrafficWaves(ctx, c, actors, 1, 0, nil, expected, &mu)

				// Scale up 2 -> 5 so pod-2..4 are pure proxy pods owning 0 actors.
				c.addPod(ctx, "pod-2")
				p3 := c.addPod(ctx, "pod-3")
				p4 := c.addPod(ctx, "pod-4")
				time.Sleep(3 * time.Second)

				stop := make(chan struct{})
				var m hpaPhaseMetrics
				var wg sync.WaitGroup
				for i := range 8 {
					wg.Add(1)
					go func(worker int) {
						defer wg.Done()
						idx := worker * 5
						for {
							select {
							case <-stop:
								return
							default:
							}
							id := actors[idx%len(actors)]
							idx++
							key := fmt.Sprintf("%s-s4a-%d", id, c.seq.Add(1))
							_, err := c.incWithKey(ctx, id, key, &m)
							if err == nil {
								mu.Lock()
								expected[id]++
								mu.Unlock()
							}
							time.Sleep(300 * time.Millisecond)
						}
					}(i)
				}

				net0 := c.net.snapshot()
				time.Sleep(2 * time.Second)
				if err := c.gracefulDrainPod(p4, 15*time.Second, 5*time.Second); err != nil {
					t.Fatalf("drain pod-4: %v", err)
				}
				time.Sleep(2 * time.Second)
				if err := c.gracefulDrainPod(p3, 15*time.Second, 5*time.Second); err != nil {
					t.Fatalf("drain pod-3: %v", err)
				}
				time.Sleep(2 * time.Second)
				close(stop)
				wg.Wait()

				net := c.net.snapshot().sub(net0)
				dist, _ := c.ownershipDist(ctx, actors)
				t.Logf("[S4a LightPodFirst 5->3] %s | handoffs=%d (ok=%d timeout=%d err=%d) | owners: %s",
					m.summary(), net.handoffs, net.handoffOK, net.handoffTimeouts, net.handoffErrs, formatDist(dist))

				if m.errUnavail+m.errOverloaded+m.errOther != 0 {
					t.Fatalf("expected 0 errors draining light proxy pods, got %s", m.summary())
				}
				c.verifyExactCounts(ctx, expected)
				time.Sleep(3 * time.Second)
			})
		})

		t.Run("4b_HeavyPodStaggered", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defer durable.IsolateTestZstd()()
				ctx := t.Context()
				cfg := defaultHPAConfig()
				c := newHPACluster(t, 402, cfg)
				defer func() {
					c.closeAll()
					synctest.Wait()
				}()

				c.addPod(ctx, "pod-0")
				c.addPod(ctx, "pod-1")
				c.addPod(ctx, "pod-2")
				p3 := c.addPod(ctx, "pod-3")
				p4 := c.addPod(ctx, "pod-4")
				time.Sleep(3 * time.Second)

				actors := actorList("heavy", 50)
				expected := make(map[string]int64)
				var mu sync.Mutex
				runTrafficWaves(ctx, c, actors, 1, 0, nil, expected, &mu)
				distBefore, _ := c.ownershipDist(ctx, actors)

				stop := make(chan struct{})
				var m hpaPhaseMetrics
				var retries atomic.Int64
				var wg sync.WaitGroup
				for i := range 10 {
					wg.Add(1)
					go func(worker int) {
						defer wg.Done()
						idx := worker * 5
						for {
							select {
							case <-stop:
								return
							default:
							}
							id := actors[idx%len(actors)]
							idx++
							key := fmt.Sprintf("%s-s4b-%d", id, c.seq.Add(1))
							n, err := c.incSettled(ctx, id, key, &m)
							retries.Add(n)
							if err == nil {
								mu.Lock()
								expected[id]++
								mu.Unlock()
							} else {
								t.Errorf("mutation %s failed after retries: %v", key, err)
							}
							time.Sleep(300 * time.Millisecond)
						}
					}(i)
				}

				net0 := c.net.snapshot()
				time.Sleep(2 * time.Second)
				if err := c.gracefulDrainPod(p4, 15*time.Second, 5*time.Second); err != nil {
					t.Fatalf("drain pod-4: %v", err)
				}
				time.Sleep(4 * time.Second)
				if err := c.gracefulDrainPod(p3, 15*time.Second, 5*time.Second); err != nil {
					t.Fatalf("drain pod-3: %v", err)
				}
				time.Sleep(4 * time.Second)
				close(stop)
				wg.Wait()

				net := c.net.snapshot().sub(net0)
				distAfter, _ := c.ownershipDist(ctx, actors)
				t.Logf("[S4b HeavyPodStaggered 5->3] %s | clientRetries=%d | handoffs=%d (ok=%d timeout=%d err=%d)",
					m.summary(), retries.Load(), net.handoffs, net.handoffOK, net.handoffTimeouts, net.handoffErrs)
				t.Logf("[S4b owners before] %s", formatDist(distBefore))
				t.Logf("[S4b owners after]  %s", formatDist(distAfter))

				if distAfter["pod-3"]+distAfter["pod-4"] != 0 {
					t.Fatalf("drained pods still own actors: %s", formatDist(distAfter))
				}
				c.verifyExactCounts(ctx, expected)
				time.Sleep(3 * time.Second)
			})
		})
	})

	t.Run("S5_ScaleDown_Aggressive_Simultaneous_6to3_And_HandoffBlocking", func(t *testing.T) {
		for _, policy := range []string{"static", "adaptive"} {
			t.Run("5a_Simultaneous_6to3_"+policy, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					defer durable.IsolateTestZstd()()
					ctx := t.Context()
					cfg := defaultHPAConfig()
					cfg.evictionPolicy = policy
					cfg.restoreGetDelay = 400 * time.Millisecond
					c := newHPACluster(t, 501, cfg)
					defer func() {
						c.closeAll()
						synctest.Wait()
					}()

					c.addPod(ctx, "pod-0")
					c.addPod(ctx, "pod-1")
					c.addPod(ctx, "pod-2")
					p3 := c.addPod(ctx, "pod-3")
					p4 := c.addPod(ctx, "pod-4")
					p5 := c.addPod(ctx, "pod-5")
					time.Sleep(3 * time.Second)

					actors := actorList("sim", 60)
					expected := make(map[string]int64)
					var mu sync.Mutex
					// Track initial warmup rejections (static caps at 3 concurrent 2 GiB restores per pod on 7 GiB DiskHigh).
					var warmMetrics hpaPhaseMetrics
					runTrafficWaves(ctx, c, actors, 1, 0, &warmMetrics, expected, &mu)
					// Retry any rejected actors sequentially so both policies enter 6->3 with 60/60 actors owned.
					for _, id := range actors {
						if _, ok := expected[id]; !ok {
							runTrafficWaves(ctx, c, []string{id}, 1, 0, nil, expected, &mu)
						}
					}
					distBefore, _ := c.ownershipDist(ctx, actors)
					t.Logf("[S5a %s warmup] %s", policy, warmMetrics.summary())
					// Only definite rejections may be retried above with a new key.
					if len(expected) != len(actors) || warmMetrics.errUnavail+warmMetrics.errOther != 0 {
						t.Fatalf("warmup wrote %d/%d actors: %s", len(expected), len(actors), warmMetrics.summary())
					}

					stop := make(chan struct{})
					var m hpaPhaseMetrics
					var wg sync.WaitGroup
					for i := range 20 {
						wg.Add(1)
						go func(worker int) {
							defer wg.Done()
							idx := worker * 3
							for {
								select {
								case <-stop:
									return
								default:
								}
								id := actors[idx%len(actors)]
								idx++
								key := fmt.Sprintf("%s-s5a-%d", id, c.seq.Add(1))
								_, err := c.incSettled(ctx, id, key, &m)
								if err == nil {
									mu.Lock()
									expected[id]++
									mu.Unlock()
								} else {
									t.Errorf("mutation %s failed after replays: %v", key, err)
								}
								time.Sleep(250 * time.Millisecond)
							}
						}(i)
					}

					net0 := c.net.snapshot()
					st0 := c.store.snapshot()
					time.Sleep(1 * time.Second)

					// Terminate 3 pods simultaneously.
					okStart, _ := m.counts()
					var drainWG sync.WaitGroup
					for _, p := range []*hpaPod{p3, p4, p5} {
						drainWG.Add(1)
						go func(pod *hpaPod) {
							defer drainWG.Done()
							if err := c.gracefulDrainPod(pod, 15*time.Second, 5*time.Second); err != nil {
								t.Errorf("drain %s: %v", pod.name, err)
							}
						}(p)
					}
					drainWG.Wait()
					okDrained, _ := m.counts()
					time.Sleep(2 * time.Second) // let survivors settle
					okSettled, unavailSettled := m.counts()
					time.Sleep(2 * time.Second)
					close(stop)
					wg.Wait()
					okEnd, unavailEnd := m.counts()

					net := c.net.snapshot().sub(net0)
					st := c.store.snapshot().sub(st0)
					distAfter, _ := c.ownershipDist(ctx, actors)
					t.Logf("[S5a %s 6->3] %s | handoffs=%d (ok=%d timeout=%d err=%d) | restoreGET=%d",
						policy, m.summary(), net.handoffs, net.handoffOK, net.handoffTimeouts, net.handoffErrs, st.getsRestore)
					t.Logf("[S5a %s before] %s", policy, formatDist(distBefore))
					t.Logf("[S5a %s after]  %s", policy, formatDist(distAfter))

					if distAfter["pod-3"]+distAfter["pod-4"]+distAfter["pod-5"] != 0 {
						t.Fatalf("drained pods still own actors: %s", formatDist(distAfter))
					}
					if okDrained == okStart || okEnd == okSettled {
						t.Fatalf("no successful writes during or after drain: %s", m.summary())
					}
					// The router does not resend non-retryable calls, so a few first
					// attempts may fail during handoff, but none once it settles. The
					// static policy may still reject lazy restores as overloaded.
					if errs := m.total - m.ok; errs*20 > m.total || m.errOther != 0 || unavailEnd != unavailSettled {
						t.Fatalf("unexpected write errors (%d unavailable after drain settled): %s", unavailEnd-unavailSettled, m.summary())
					}
					if policy == "adaptive" && m.errOverloaded != 0 {
						t.Fatalf("adaptive policy rejected writes: %s", m.summary())
					}
					if net.handoffOK == 0 || policy == "adaptive" && net.handoffOK != net.handoffs {
						t.Fatalf("handoffs failed: %+v", net)
					}
					c.verifyExactCounts(ctx, expected)
					time.Sleep(3 * time.Second)
				})
			})
		}

		t.Run("5b_Drain_HeadOfLine_Blocking", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defer durable.IsolateTestZstd()()
				ctx := t.Context()
				cfg := defaultHPAConfig()
				cfg.evictionPolicy = "adaptive"
				cfg.restoreGetDelay = 1200 * time.Millisecond
				c := newHPACluster(t, 502, cfg)
				defer func() {
					c.closeAll()
					synctest.Wait()
				}()

				// Boot pod-0 alone and warm up 48 actors so pod-0 owns ALL 48 (>32 Drain workers).
				p0 := c.addPod(ctx, "pod-0")
				time.Sleep(2 * time.Second)
				actors := actorList("hol", 48)
				expected := make(map[string]int64)
				var mu sync.Mutex
				runTrafficWaves(ctx, c, actors, 1, 0, nil, expected, &mu)
				// Give actors 0..31 extra hits so Drain sorts them ahead of 32..47.
				runTrafficWaves(ctx, c, actors[:32], 2, 0, nil, expected, &mu)

				// Join pod-1 and pod-2 (4 total m.warming slots across the 2 survivors).
				c.addPod(ctx, "pod-1")
				c.addPod(ctx, "pod-2")
				time.Sleep(3 * time.Second)

				distBefore, _ := c.ownershipDist(ctx, actors)
				if distBefore["pod-0"] != 48 {
					t.Fatalf("expected pod-0 to own 48 actors, got %s", formatDist(distBefore))
				}

				// Record exact virtual release times once drain begins.
				drainStart := time.Now()
				var coolMetrics hpaPhaseMetrics
				var hotMetrics hpaPhaseMetrics
				stop := make(chan struct{})
				var wg sync.WaitGroup
				// Hammer cooler actors (32..47) and hotter actors (0..15) during drain.
				for _, id := range actors[32:] {
					wg.Add(1)
					go func(actorID string) {
						defer wg.Done()
						for {
							select {
							case <-stop:
								return
							default:
							}
							key := fmt.Sprintf("%s-cool-%d", actorID, c.seq.Add(1))
							_, err := c.incSettled(ctx, actorID, key, &coolMetrics)
							if err == nil {
								mu.Lock()
								expected[actorID]++
								mu.Unlock()
							} else {
								t.Errorf("mutation %s failed after replays: %v", key, err)
							}
							time.Sleep(500 * time.Millisecond)
						}
					}(id)
				}
				for _, id := range actors[:16] {
					wg.Add(1)
					go func(actorID string) {
						defer wg.Done()
						for {
							select {
							case <-stop:
								return
							default:
							}
							key := fmt.Sprintf("%s-hot-%d", actorID, c.seq.Add(1))
							_, err := c.incSettled(ctx, actorID, key, &hotMetrics)
							if err == nil {
								mu.Lock()
								expected[actorID]++
								mu.Unlock()
							} else {
								t.Errorf("mutation %s failed after replays: %v", key, err)
							}
							time.Sleep(500 * time.Millisecond)
						}
					}(id)
				}

				net0 := c.net.snapshot()
				beginDrainAt := time.Now()
				if err := c.gracefulDrainPod(p0, 2*time.Second, 1*time.Second); err != nil {
					t.Fatalf("drain pod-0: %v", err)
				}
				drainDoneAt := time.Now()
				close(stop)
				wg.Wait()

				net := c.net.snapshot().sub(net0)
				rels := c.store.releaseEventsSince(drainStart)
				var firstRel, rel32, rel33, lastRel time.Duration
				// With 0 active streams, DrainStreams returns immediately; Drain starts right after the 2s endpointDelay.
				releaseOrigin := beginDrainAt.Add(2 * time.Second)
				if len(rels) > 0 {
					firstRel = rels[0].at.Sub(releaseOrigin)
					lastRel = rels[len(rels)-1].at.Sub(releaseOrigin)
				}
				if len(rels) >= 32 {
					rel32 = rels[31].at.Sub(releaseOrigin)
				}
				if len(rels) >= 33 {
					rel33 = rels[32].at.Sub(releaseOrigin)
				}

				t.Logf("[S5b HoL] totalDrain=%v releases=%d first=%v 32nd=%v 33rd=%v last=%v",
					drainDoneAt.Sub(drainStart), len(rels), firstRel, rel32, rel33, lastRel)
				t.Logf("[S5b HoL] handoffs=%d (ok=%d timeout=%d err=%d)",
					net.handoffs, net.handoffOK, net.handoffTimeouts, net.handoffErrs)
				t.Logf("[S5b HoL hot(0..15)]   %s", hotMetrics.summary())
				t.Logf("[S5b HoL cool(32..47)] %s", coolMetrics.summary())

				if len(rels) != 48 {
					t.Fatalf("expected 48 actor release events, got %d", len(rels))
				}
				if gap := rel33 - rel32; gap >= time.Second {
					t.Fatalf("slow handoffs delayed the 33rd release by %v", gap)
				}
				for _, m := range []*hpaPhaseMetrics{&hotMetrics, &coolMetrics} {
					if m.ok == 0 || m.ok != m.total {
						t.Fatalf("expected only successful writes during drain, got %s", m.summary())
					}
				}
				if len(expected) != len(actors) {
					t.Fatalf("warmup wrote %d/%d actors", len(expected), len(actors))
				}
				c.verifyExactCounts(ctx, expected)
				time.Sleep(3 * time.Second)
			})
		})
	})

	t.Run("S6_ScaleDown_AbruptSIGKILL_UnderLoad", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			defer durable.IsolateTestZstd()()
			ctx := t.Context()
			cfg := defaultHPAConfig()
			cfg.ttl = 15 * time.Second
			c := newHPACluster(t, 601, cfg)
			defer func() {
				c.closeAll()
				synctest.Wait()
			}()

			c.addPod(ctx, "pod-0")
			c.addPod(ctx, "pod-1")
			c.addPod(ctx, "pod-2")
			p3 := c.addPod(ctx, "pod-3")
			time.Sleep(3 * time.Second)

			actors := actorList("kill", 40)
			expected := make(map[string]int64)
			var mu sync.Mutex
			runTrafficWaves(ctx, c, actors, 1, 0, nil, expected, &mu)
			distBefore, epochsBefore := c.ownershipDist(ctx, actors)

			// Partition actors into victim (pod-3) vs survivor (pod-0..2).
			var victimActors, survivorActors []string
			for _, id := range actors {
				owner, _, _, err := c.readyPods()[0].pub.Cluster(seal.Token{}).Owner(ctx, actor.Key{Namespace: "counter", ID: id})
				if err != nil {
					t.Fatal(err)
				}
				if c.ownerName(owner) == "pod-3" {
					victimActors = append(victimActors, id)
				} else {
					survivorActors = append(survivorActors, id)
				}
			}
			if len(victimActors) == 0 {
				t.Fatalf("expected pod-3 to own some actors: %s", formatDist(distBefore))
			}

			var victimMetrics, survivorMetrics hpaPhaseMetrics
			var firstRecovered atomic.Int64 // nanos since killAt
			killAt := time.Now()
			c.sigkillPod(p3)
			stranded, _ := c.ownershipDist(ctx, victimActors)
			if stranded[p3.name] != len(victimActors) || len(c.store.releaseEventsSince(killAt)) != 0 {
				t.Fatalf("SIGKILL released actors: %s", formatDist(stranded))
			}

			// Non-retryable calls can keep forwarding until discovery drops the
			// dead peer. Allow another full TTL for unchanged heartbeat checks.
			stop := make(chan struct{})
			var wg sync.WaitGroup
			for _, id := range victimActors {
				wg.Add(1)
				go func(actorID string) {
					defer wg.Done()
					for {
						select {
						case <-stop:
							return
						default:
						}
						key := fmt.Sprintf("%s-vic-%d", actorID, c.seq.Add(1))
						_, err := c.incWithKey(ctx, actorID, key, &victimMetrics)
						if err == nil {
							elapsed := int64(time.Since(killAt))
							for {
								cur := firstRecovered.Load()
								if cur != 0 && cur <= elapsed {
									break
								}
								if firstRecovered.CompareAndSwap(cur, elapsed) {
									break
								}
							}
							mu.Lock()
							expected[actorID]++
							mu.Unlock()
						}
						time.Sleep(1 * time.Second)
					}
				}(id)
			}
			for _, id := range survivorActors {
				wg.Add(1)
				go func(actorID string) {
					defer wg.Done()
					for {
						select {
						case <-stop:
							return
						default:
						}
						key := fmt.Sprintf("%s-sur-%d", actorID, c.seq.Add(1))
						_, err := c.incWithKey(ctx, actorID, key, &survivorMetrics)
						if err == nil {
							mu.Lock()
							expected[actorID]++
							mu.Unlock()
						}
						time.Sleep(1 * time.Second)
					}
				}(id)
			}

			time.Sleep(3 * cfg.ttl)
			close(stop)
			wg.Wait()

			distAfter, epochsAfter := c.ownershipDist(ctx, actors)
			bumpedVictim := 0
			for _, id := range victimActors {
				if epochsAfter[id] > epochsBefore[id] {
					bumpedVictim++
				}
			}

			t.Logf("[S6 SIGKILL] before=%s | after=%s", formatDist(distBefore), formatDist(distAfter))
			t.Logf("[S6 SIGKILL] victimActors=%d firstRecovery=%v epochBumps=%d/%d",
				len(victimActors), time.Duration(firstRecovered.Load()), bumpedVictim, len(victimActors))
			t.Logf("[S6 SIGKILL victim]   %s", victimMetrics.summary())
			t.Logf("[S6 SIGKILL survivor] %s", survivorMetrics.summary())

			if survivorMetrics.errUnavail+survivorMetrics.errOverloaded+survivorMetrics.errOther != 0 {
				t.Fatalf("expected 0 errors on surviving actors, got %s", survivorMetrics.summary())
			}
			if victimMetrics.errUnavail == 0 {
				t.Fatal("expected transient 503 outage for victim actors during TTL expiry")
			}
			if time.Duration(firstRecovered.Load()) < cfg.ttl {
				t.Fatalf("expected recovery after >= TTL (%v), got %v", cfg.ttl, time.Duration(firstRecovered.Load()))
			}
			if victimMetrics.ok == 0 || bumpedVictim != len(victimActors) || distAfter[p3.name] != 0 {
				t.Fatalf("incomplete takeover: %d/%d epoch bumps, owners: %s", bumpedVictim, len(victimActors), formatDist(distAfter))
			}
			c.verifyExactCounts(ctx, expected)
			time.Sleep(3 * time.Second)
		})
	})
}
