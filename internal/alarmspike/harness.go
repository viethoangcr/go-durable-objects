package alarmspike

import (
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"time"
)

// Timing constants matching durable/lease.go and actor/alarm.go defaults.
const (
	BaseTimeMs      int64 = 1_800_000_000_000 // ~2027-01-15 UTC
	LeaseTTLMs      int64 = 20_000
	DiscoverTickMs  int64 = 3_333
	TakeoverDelayMs int64 = 25_000 // TTL/4 + TTL/6 + TTL midpoint
	ShardDropMs     int64 = 20_000 // TTL midpoint when peers drop dead node from rendezvous
	HandlerMaxMs    int64 = 15 * 60_000
)

// Delivery and routing sentinel errors modeled by Sim.
var (
	ErrDeliveryRetry = errors.New("delivery transient failure, retry")
	ErrUnsettled     = errors.New("hint transition still matches manifest")
	ErrOverloaded    = errors.New("node overloaded")
	ErrClockEarly    = errors.New("alarm not yet due on actor owner clock")
	ErrOwnerDead     = errors.New("actor owner dead, awaiting takeover")
)

// ActorKey identifies one actor within a namespace.
type ActorKey struct {
	NS string
	ID string
}

// LeaderKey returns the manifest object key for k.
func (k ActorKey) LeaderKey() string {
	return "meta/do/" + k.NS + "/" + k.ID + "/leader.json"
}

// LeaderManifest models leader.json fields relevant to alarm delivery and fencing.
type LeaderManifest struct {
	Generation int64  `json:"g"`
	Transition int64  `json:"t"`
	Owner      int    `json:"o"`
	Alarm      string `json:"a,omitempty"`
	AlarmAtMs  int64  `json:"at,omitempty"`
	RetryCount int    `json:"r,omitempty"`
	Deleted    bool   `json:"d,omitempty"`
}

// MemberEventKind classifies a cluster membership change.
type MemberEventKind int

// Membership event kinds delivered to Algorithm.OnMembersChanged.
const (
	MemberJoined MemberEventKind = iota + 1
	MemberDrained
	MemberCrashed
)

// NamespaceBehavior controls simulated handler execution for a namespace.
type NamespaceBehavior struct {
	Handled      bool
	HandlerDurMs int64 // simulated external I/O + commit duration
	FailTimes    int   // fail first N executions per actor (to test 2,4,8..64s retries)
}

// NodeConfig defines per-node resource limits and simulation knobs.
type NodeConfig struct {
	TimerCap           int   // max timers in memory (e.g. 100_000, or lower in stress tests)
	TimerMaxBytes      int64 // byte budget for adaptive algorithms (0 = derive from TimerCap*256)
	BaseConcurrency    int   // baseline delivery concurrency (64)
	MinConcurrency     int   // adaptive min (4)
	MaxConcurrency     int   // adaptive max (256)
	SupportsStartAfter bool  // S3/R2 = true, Azure Blob = false
	LegacyMode         bool  // simulate pre-upgrade node running baseline 5.5m writer horizon
	ClockSkewMs        int64 // local clock offset relative to true time
	PodMemPressurePct  float64
	OverloadThreshold  int // if > 0, return ErrOverloaded when node in-flight deliveries exceed this
}

// DefaultNodeConfig returns production-matching default node limits.
func DefaultNodeConfig() NodeConfig {
	return NodeConfig{
		TimerCap:           100_000,
		TimerMaxBytes:      24 << 20, // 24 MiB
		BaseConcurrency:    64,
		MinConcurrency:     4,
		MaxConcurrency:     256,
		SupportsStartAfter: true,
	}
}

// Algorithm is the pluggable alarm discovery, timer, delivery, and cleanup strategy
// implemented by every spike A0..A6.
type Algorithm interface {
	Name() string
	UsesTimeFirstKeys() bool
	InitNode(n *Node)
	OnNodeStop(n *Node)
	OnAlarmReplaced(n *Node, oldHint, newHint string, newDueMs int64)
	OnUnconfirmedAlarm(n *Node, hint string, dueMs int64)
	OnActorTakeover(n *Node, hint string, dueMs int64)
	OnMembersChanged(n *Node, kind MemberEventKind, subjectNodeID int, prevOwners, newOwners [AlarmShards]int)
	OnReceiveNotify(n *Node, shard int, earliestDueMs int64) bool
	OnReceivePushHint(n *Node, hint string, dueMs int64) bool
	PeakTimerBytes(n *Node) int64
	ActiveGoroutines(n *Node) int
}

// --- Discrete event queue ---

type simEvent struct {
	atMs int64
	seq  int64
	fn   func()
}

type eventHeap []simEvent

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].atMs != h[j].atMs {
		return h[i].atMs < h[j].atMs
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(simEvent)) }
func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	v := old[n-1]
	old[n-1] = simEvent{}
	*h = old[:n-1]
	return v
}

// DeliveryRecord captures timing and metadata for one completed alarm delivery.
type DeliveryRecord struct {
	Actor       ActorKey
	Hint        string
	ScheduledAt int64
	DueMs       int64
	StartedMs   int64
	LagMs       int64
	Attempt     int
}

// SimMetrics summarizes a complete simulation run.
type SimMetrics struct {
	Algo               string
	Workload           string
	SimDurationMs      int64
	Store              StoreStats
	R2MonthlyUSD       float64
	S3MonthlyUSD       float64
	ScheduledAlarms    int64
	ExpectedDeliveries int64
	DeliveredAlarms    int64
	MissedAlarms       int64
	DuplicateRuns      int64 // handler executed >1 times for same logical alarm
	StaleChecks        int64 // settleHint rejected cancelled/replaced hint
	OverloadErrors     int64
	PeerRPCs           int64
	OverflowSignals    int64
	LagP50Ms           float64
	LagP95Ms           float64
	LagP99Ms           float64
	LagMaxMs           float64
	NSLagP99Ms         map[string]float64
	PeakTimerBytes     int64
	MaxGoroutines      int
	RemainingHints     int
}

// Sim is the deterministic multi-node cluster simulator.
type Sim struct {
	Store     *SimStore
	NowMs     int64
	RNG       *rand.Rand
	Algo      Algorithm
	NSConfig  map[string]NamespaceBehavior
	NodeCfg   NodeConfig
	Nodes     map[int]*Node
	nextNode  int
	nextGen   int64
	nextNonce int64
	nextSeq   int64
	events    eventHeap

	// Fault injection & cluster state
	RPCBlocked     map[[2]int]bool // [from, to] -> peer RPC blocked
	DeadSinceMs    map[int]int64   // nodeID -> crash timestamp (for takeover timing)
	actorFailLeft  map[ActorKey]int
	actorInFlight  map[ActorKey]string // currently executing hint
	deliveredHints map[string]int      // hint -> execution count
	committedHints map[string]bool     // hint -> cleanly committed
	expectedHints  map[string]int64    // currently active committed alarm hint -> dueMs
	scheduledAt    map[string]int64    // hint -> scheduled wall time

	// Metrics
	Deliveries      []DeliveryRecord
	ScheduledTotal  int64
	DuplicateRuns   int64
	StaleChecks     int64
	OverloadErrors  int64
	PeerRPCs        int64
	OverflowSignals int64
	MaxGoroutines   int
	PeakTimerBytes  int64
}

// Node represents one simulated godo replica.
type Node struct {
	Sim        *Sim
	ID         int
	Alive      bool
	Draining   bool
	Cfg        NodeConfig
	Algo       Algorithm // may differ per-node in rolling upgrade tests (F7)
	HandledNS  map[string]bool
	LocalAlarm map[ActorKey]string // warm session cache: actor -> current alarm hint
	Peers      map[int]peerView    // node's current discovered cluster membership
	Owners     [AlarmShards]int    // current shard -> owner nodeID view
	InFlight   int                 // active deliveries currently running on this node
	State      any                 // algorithm-specific per-node state
}

type peerView struct {
	ID       int
	Draining bool
	Legacy   bool
	NSCount  int
}

// NewSim constructs a deterministic multi-node cluster simulator.
func NewSim(seed uint64, algo Algorithm, cfg NodeConfig) *Sim {
	return &Sim{
		Store:          NewSimStore(),
		NowMs:          BaseTimeMs,
		RNG:            rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		Algo:           algo,
		NSConfig:       map[string]NamespaceBehavior{"default": {Handled: true, HandlerDurMs: 5}},
		NodeCfg:        cfg,
		Nodes:          make(map[int]*Node),
		RPCBlocked:     make(map[[2]int]bool),
		DeadSinceMs:    make(map[int]int64),
		actorFailLeft:  make(map[ActorKey]int),
		actorInFlight:  make(map[ActorKey]string),
		deliveredHints: make(map[string]int),
		committedHints: make(map[string]bool),
		expectedHints:  make(map[string]int64),
		scheduledAt:    make(map[string]int64),
	}
}

// At schedules fn to run at virtual timestamp atMs.
func (s *Sim) At(atMs int64, fn func()) {
	if atMs < s.NowMs {
		atMs = s.NowMs
	}
	s.nextSeq++
	heap.Push(&s.events, simEvent{atMs: atMs, seq: s.nextSeq, fn: fn})
}

// After schedules fn to run delayMs after the current virtual time.
func (s *Sim) After(delayMs int64, fn func()) {
	s.At(s.NowMs+max(delayMs, 0), fn)
}

// RunUntil advances the virtual clock through all events up to endMs.
func (s *Sim) RunUntil(endMs int64) {
	for s.events.Len() > 0 && s.events[0].atMs <= endMs {
		ev := heap.Pop(&s.events).(simEvent)
		s.NowMs = ev.atMs
		ev.fn()
		s.sampleResources()
	}
	if s.NowMs < endMs {
		s.NowMs = endMs
	}
	s.sampleResources()
}

func (s *Sim) sampleResources() {
	var totalBytes int64
	maxG := 0
	for _, n := range s.Nodes {
		if !n.Alive {
			continue
		}
		b := n.Algo.PeakTimerBytes(n)
		if b > totalBytes {
			totalBytes = b
		}
		g := n.Algo.ActiveGoroutines(n)
		if g > maxG {
			maxG = g
		}
	}
	if totalBytes > s.PeakTimerBytes {
		s.PeakTimerBytes = totalBytes
	}
	if maxG > s.MaxGoroutines {
		s.MaxGoroutines = maxG
	}
}

// NowMs returns the node's local clock reading including any injected skew.
func (n *Node) NowMs() int64 {
	return n.Sim.NowMs + n.Cfg.ClockSkewMs
}

// IsSingleNode reports whether n currently sees no other peers.
func (n *Node) IsSingleNode() bool {
	return len(n.Peers) <= 1
}

// HasLegacyPeer reports whether any live non-draining peer is running legacy 5.5m horizon.
func (n *Node) HasLegacyPeer() bool {
	for _, p := range n.Peers {
		if !p.Draining && p.Legacy {
			return true
		}
	}
	return false
}

// OwnsShard reports whether n is the rendezvous owner of shard.
func (n *Node) OwnsShard(shard int) bool {
	if !n.Alive || n.Draining {
		return false
	}
	return n.Owners[shard] == n.ID
}

// ShardOwner returns the node ID currently owning shard in n's peer view.
func (n *Node) ShardOwner(shard int) int {
	return n.Owners[shard]
}

// AddNode boots a new node into the cluster.
func (s *Sim) AddNode(overrideCfg *NodeConfig, overrideAlgo Algorithm) *Node {
	s.nextNode++
	id := s.nextNode
	cfg := s.NodeCfg
	if overrideCfg != nil {
		cfg = *overrideCfg
	}
	algo := s.Algo
	if overrideAlgo != nil {
		algo = overrideAlgo
	}
	handled := make(map[string]bool)
	for ns, b := range s.NSConfig {
		if b.Handled {
			handled[ns] = true
		}
	}
	n := &Node{
		Sim:        s,
		ID:         id,
		Alive:      true,
		Cfg:        cfg,
		Algo:       algo,
		HandledNS:  handled,
		LocalAlarm: make(map[ActorKey]string),
		Peers:      make(map[int]peerView),
	}
	s.Nodes[id] = n
	// Initial peer view: all currently alive nodes.
	n.Peers = s.buildCurrentPeerView()
	n.Owners = computeShardOwners(n.Peers)
	algo.InitNode(n)

	// Notify existing alive nodes after discovery tick (~1..3.3s).
	for _, other := range s.Nodes {
		if other.ID == id || !other.Alive {
			continue
		}
		peer := other
		delay := 500 + s.RNG.Int64N(DiscoverTickMs)
		s.After(delay, func() {
			if !peer.Alive {
				return
			}
			prev := peer.Owners
			peer.Peers[id] = peerView{ID: id, Draining: n.Draining, Legacy: n.Cfg.LegacyMode, NSCount: len(n.HandledNS)}
			peer.Owners = computeShardOwners(peer.Peers)
			peer.Algo.OnMembersChanged(peer, MemberJoined, id, prev, peer.Owners)
		})
	}
	return n
}

// CrashNode abruptly kills a node: loses memory/timers/connections immediately;
// peers detect missing shard owner at ~17..23s and takeover actors at ~22..28s.
func (s *Sim) CrashNode(nodeID int) {
	n := s.Nodes[nodeID]
	if n == nil || !n.Alive {
		return
	}
	n.Alive = false
	s.Store.CutNodes[nodeID] = true
	s.DeadSinceMs[nodeID] = s.NowMs
	n.Algo.OnNodeStop(n)
	n.LocalAlarm = make(map[ActorKey]string)
	n.InFlight = 0

	// Peers detect crash at ShardDropMs +/- DiscoverTickMs/2 (18.3..21.7s -> ~17..23s).
	for _, other := range s.Nodes {
		if !other.Alive || other.ID == nodeID {
			continue
		}
		peer := other
		detectDelay := ShardDropMs - DiscoverTickMs/2 + s.RNG.Int64N(DiscoverTickMs)
		s.After(detectDelay, func() {
			if !peer.Alive {
				return
			}
			prev := peer.Owners
			delete(peer.Peers, nodeID)
			peer.Owners = computeShardOwners(peer.Peers)
			peer.Algo.OnMembersChanged(peer, MemberCrashed, nodeID, prev, peer.Owners)
		})
	}
}

// DrainNode gracefully stops a node: peers see .draining within ~3.3s and take over shards.
func (s *Sim) DrainNode(nodeID int) {
	n := s.Nodes[nodeID]
	if n == nil || !n.Alive {
		return
	}
	n.Draining = true
	// Release all local actor ownership cleanly.
	for k := range n.LocalAlarm {
		if raw, ver, err := s.Store.Get(n.ID, s.NowMs, k.LeaderKey()); err == nil {
			var m LeaderManifest
			_ = json.Unmarshal([]byte(raw), &m)
			if m.Owner == n.ID {
				m.Owner = 0
				m.Transition++
				b, _ := json.Marshal(m)
				_, _, _ = s.Store.PutIfMatch(n.ID, s.NowMs, k.LeaderKey(), string(b), ver)
			}
		}
	}
	n.LocalAlarm = make(map[ActorKey]string)
	n.Alive = false
	n.Algo.OnNodeStop(n)

	for _, other := range s.Nodes {
		if !other.Alive || other.ID == nodeID {
			continue
		}
		peer := other
		detectDelay := 300 + s.RNG.Int64N(DiscoverTickMs)
		s.After(detectDelay, func() {
			if !peer.Alive {
				return
			}
			prev := peer.Owners
			delete(peer.Peers, nodeID)
			peer.Owners = computeShardOwners(peer.Peers)
			peer.Algo.OnMembersChanged(peer, MemberDrained, nodeID, prev, peer.Owners)
		})
	}
}

func (s *Sim) buildCurrentPeerView() map[int]peerView {
	out := make(map[int]peerView)
	for _, n := range s.Nodes {
		if n.Alive {
			out[n.ID] = peerView{ID: n.ID, Draining: n.Draining, Legacy: n.Cfg.LegacyMode, NSCount: len(n.HandledNS)}
		}
	}
	return out
}

// AliveNodes returns all live non-draining nodes ordered by ID.
func (s *Sim) AliveNodes() []*Node {
	var out []*Node
	for _, n := range s.Nodes {
		if n.Alive && !n.Draining {
			out = append(out, n)
		}
	}
	slices.SortFunc(out, func(a, b *Node) int { return a.ID - b.ID })
	return out
}

// computeShardOwners implements godo's rendezvous hashing (preferredAlarmSystem).
func computeShardOwners(peers map[int]peerView) [AlarmShards]int {
	var owners [AlarmShards]int
	maxNS := 0
	for _, p := range peers {
		if !p.Draining && p.NSCount > maxNS {
			maxNS = p.NSCount
		}
	}
	for shard := range AlarmShards {
		var bestID int
		var bestScore uint64
		found := false
		for _, p := range peers {
			if p.Draining || p.NSCount < maxNS {
				continue
			}
			score := rendezvousScore(shard, p.ID)
			if !found || score > bestScore || (score == bestScore && p.ID < bestID) {
				bestScore = score
				bestID = p.ID
				found = true
			}
		}
		owners[shard] = bestID
	}
	return owners
}

func rendezvousScore(shard, nodeID int) uint64 {
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(shard))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(nodeID))
	sum := sha256.Sum256(buf[:])
	return binary.LittleEndian.Uint64(sum[:8])
}

func (s *Sim) formatHint(n *Node, shard int, dueMs int64, ns, actorID string, gen int64) string {
	s.nextNonce++
	if n.Algo.UsesTimeFirstKeys() {
		return FormatTimeFirstHint(shard, dueMs, ns, actorID, gen, s.nextNonce)
	}
	return FormatHint(shard, dueMs, ns, actorID, gen, s.nextNonce)
}

// SetAlarm executes godo's exact hint-before-CAS protocol on writerNode.
func (s *Sim) SetAlarm(writerID int, ns, actorID string, dueMs int64) (string, error) {
	n := s.Nodes[writerID]
	if n == nil || !n.Alive {
		return "", ErrNodeCut
	}
	k := ActorKey{NS: ns, ID: actorID}
	m, ver, err := s.loadOrInitManifest(n.ID, k)
	if err != nil {
		return "", err
	}
	oldHint := m.Alarm
	shard := ActorShard(ns, actorID)
	hint := s.formatHint(n, shard, dueMs, ns, actorID, m.Generation)

	// Step 1: Write hint BEFORE manifest CAS, storing current m.Transition as guard!
	if _, _, err := s.Store.PutIfAbsent(n.ID, s.NowMs, hint, fmt.Sprintf("%d", m.Transition)); err != nil {
		return "", err
	}
	// Step 2: CAS leader.json
	m.Owner = n.ID
	m.Transition++
	m.Alarm = hint
	m.AlarmAtMs = dueMs
	m.RetryCount = 0
	raw, _ := json.Marshal(m)
	_, applied, err := s.Store.PutIfMatch(n.ID, s.NowMs, k.LeaderKey(), string(raw), ver)
	if errors.Is(err, ErrOutcomeUnknown) {
		// Unconfirmed save: notify algorithm just like durable/journal_publish.go:55.
		if s.Store.LoseCASApplies {
			delete(s.expectedHints, oldHint)
			if s.NSConfig[ns].Handled {
				s.expectedHints[hint] = dueMs
			}
			s.scheduledAt[hint] = s.NowMs
			s.ScheduledTotal++
		}
		n.Algo.OnUnconfirmedAlarm(n, hint, dueMs)
		return hint, err
	}
	if err != nil {
		return "", err
	}
	if !applied {
		return "", ErrConflict
	}
	n.LocalAlarm[k] = hint
	delete(s.expectedHints, oldHint)
	if s.NSConfig[ns].Handled {
		s.expectedHints[hint] = dueMs
	}
	s.scheduledAt[hint] = s.NowMs
	s.ScheduledTotal++
	if b, ok := s.NSConfig[ns]; ok && b.FailTimes > 0 {
		s.actorFailLeft[k] = b.FailTimes
	}
	n.Algo.OnAlarmReplaced(n, oldHint, hint, dueMs)
	return hint, nil
}

// CancelAlarm cancels an actor's scheduled alarm.
func (s *Sim) CancelAlarm(writerID int, ns, actorID string) error {
	n := s.Nodes[writerID]
	if n == nil || !n.Alive {
		return ErrNodeCut
	}
	k := ActorKey{NS: ns, ID: actorID}
	m, ver, err := s.loadOrInitManifest(n.ID, k)
	if err != nil {
		return err
	}
	oldHint := m.Alarm
	if oldHint == "" {
		return nil
	}
	m.Owner = n.ID
	m.Transition++
	m.Alarm = ""
	m.AlarmAtMs = 0
	m.RetryCount = 0
	raw, _ := json.Marshal(m)
	_, applied, err := s.Store.PutIfMatch(n.ID, s.NowMs, k.LeaderKey(), string(raw), ver)
	if err != nil || !applied {
		return errors.Join(err, ErrConflict)
	}
	delete(n.LocalAlarm, k)
	delete(s.expectedHints, oldHint)
	n.Algo.OnAlarmReplaced(n, oldHint, "", 0)
	return nil
}

// EvictActor removes an actor from a node's local warm cache (simulating idle eviction).
func (s *Sim) EvictActor(nodeID int, ns, actorID string) {
	n := s.Nodes[nodeID]
	if n == nil || !n.Alive {
		return
	}
	k := ActorKey{NS: ns, ID: actorID}
	delete(n.LocalAlarm, k)
	if raw, ver, err := s.Store.Get(n.ID, s.NowMs, k.LeaderKey()); err == nil {
		var m LeaderManifest
		_ = json.Unmarshal([]byte(raw), &m)
		if m.Owner == n.ID {
			m.Owner = 0
			m.Transition++
			b, _ := json.Marshal(m)
			_, _, _ = s.Store.PutIfMatch(n.ID, s.NowMs, k.LeaderKey(), string(b), ver)
		}
	}
}

// ClaimActor simulates another node taking over an actor (triggers OnActorTakeover).
func (s *Sim) ClaimActor(nodeID int, ns, actorID string) error {
	n := s.Nodes[nodeID]
	if n == nil || !n.Alive {
		return ErrNodeCut
	}
	k := ActorKey{NS: ns, ID: actorID}
	m, ver, err := s.loadOrInitManifest(n.ID, k)
	if err != nil {
		return err
	}
	if m.Owner != 0 && m.Owner != n.ID {
		if !s.canTakeover(m.Owner) {
			return ErrOwnerDead
		}
	}
	m.Owner = n.ID
	m.Transition++
	b, _ := json.Marshal(m)
	_, applied, err := s.Store.PutIfMatch(n.ID, s.NowMs, k.LeaderKey(), string(b), ver)
	if err != nil || !applied {
		return ErrConflict
	}
	if m.Alarm != "" {
		n.LocalAlarm[k] = m.Alarm
		n.Algo.OnActorTakeover(n, m.Alarm, m.AlarmAtMs)
	}
	return nil
}

func (s *Sim) canTakeover(ownerID int) bool {
	if ownerID == 0 {
		return true
	}
	owner := s.Nodes[ownerID]
	if owner == nil {
		return true
	}
	if owner.Alive && !owner.Draining {
		return false
	}
	deadAt, ok := s.DeadSinceMs[ownerID]
	if !ok {
		return true // drained cleanly
	}
	return s.NowMs-deadAt >= TakeoverDelayMs
}

func (s *Sim) loadOrInitManifest(nodeID int, k ActorKey) (LeaderManifest, int64, error) {
	raw, ver, err := s.Store.Get(nodeID, s.NowMs, k.LeaderKey())
	if errors.Is(err, ErrNotFound) {
		s.nextGen++
		return LeaderManifest{Generation: s.nextGen, Transition: 1}, 0, nil
	}
	if err != nil {
		return LeaderManifest{}, 0, err
	}
	var m LeaderManifest
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return LeaderManifest{}, 0, err
	}
	return m, ver, nil
}

// DeliverHint runs godo's exact delivery protocol (hasAlarm -> settleHint -> route ->
// execute handler async -> commit/retry) and invokes onDone(rttMs, err) when finished.
func (s *Sim) DeliverHint(caller *Node, hint string, settleGraceMs int64, onDone func(rttMs float64, err error)) {
	if !caller.Alive {
		onDone(0, ErrNodeCut)
		return
	}
	h, ok := ParseHint(hint)
	if !ok || !caller.HandledNS[h.NS] {
		onDone(0, nil)
		return
	}
	k := ActorKey{NS: h.NS, ID: h.ActorID}
	startMs := s.NowMs

	m, ver, wanted, err := s.verifyHintWanted(caller, k, h, hint, settleGraceMs)
	if err != nil || !wanted {
		onDone(float64(s.NowMs-startMs), err)
		return
	}
	target, err := s.resolveDeliveryTarget(caller, k, m, ver, hint)
	if err != nil {
		onDone(0, err)
		return
	}
	if h.DueMs > target.NowMs() {
		onDone(0, ErrClockEarly)
		return
	}
	if target.Cfg.OverloadThreshold > 0 && target.InFlight >= target.Cfg.OverloadThreshold {
		s.OverloadErrors++
		onDone(5, ErrOverloaded)
		return
	}
	if cur, busy := s.actorInFlight[k]; busy {
		if cur == hint {
			onDone(1, nil)
			return
		}
		onDone(1, ErrOverloaded)
		return
	}

	s.actorInFlight[k] = hint
	target.InFlight++
	if s.deliveredHints[hint] > 0 {
		s.DuplicateRuns++
	}
	s.deliveredHints[hint]++
	attempt := s.deliveredHints[hint]

	durMs := s.handlerDurationMs(target, h.NS)
	execStartMs := s.NowMs
	s.After(durMs, func() {
		s.completeDelivery(target, k, h, hint, startMs, execStartMs, attempt, onDone)
	})
}

func (s *Sim) verifyHintWanted(caller *Node, k ActorKey, h ParsedHint, hint string, settleGraceMs int64) (LeaderManifest, int64, bool, error) {
	if caller.LocalAlarm[k] == hint {
		var m LeaderManifest
		var ver int64
		if obj, ok := s.Store.objs[k.LeaderKey()]; ok {
			_ = json.Unmarshal([]byte(obj.body), &m)
			ver = obj.version
		}
		return m, ver, true, nil
	}
	raw, ver, err := s.Store.Get(caller.ID, s.NowMs, k.LeaderKey())
	if errors.Is(err, ErrNotFound) {
		if _, _, gerr := s.Store.Get(caller.ID, s.NowMs, hint); gerr == nil {
			if s.NowMs-h.DueMs > settleGraceMs {
				return LeaderManifest{}, 0, false, nil
			}
			return LeaderManifest{}, 0, false, ErrUnsettled
		}
		return LeaderManifest{}, 0, false, nil
	}
	if err != nil {
		return LeaderManifest{}, 0, false, err
	}
	var m LeaderManifest
	_ = json.Unmarshal([]byte(raw), &m)
	if !m.Deleted && m.Generation == h.Gen && m.Alarm == hint {
		return m, ver, true, nil
	}
	s.StaleChecks++
	guard, _, gerr := s.Store.Get(caller.ID, s.NowMs, hint)
	if gerr == nil && guard == fmt.Sprintf("%d", m.Transition) {
		if s.NowMs-h.DueMs > settleGraceMs {
			return LeaderManifest{}, 0, false, nil
		}
		return LeaderManifest{}, 0, false, ErrUnsettled
	}
	if gerr == nil {
		_ = s.Store.Delete(caller.ID, s.NowMs, hint)
	}
	return LeaderManifest{}, 0, false, nil
}

func (s *Sim) resolveDeliveryTarget(caller *Node, k ActorKey, m LeaderManifest, ver int64, hint string) (*Node, error) {
	if m.Owner != 0 && m.Owner != caller.ID {
		ownerNode := s.Nodes[m.Owner]
		if ownerNode != nil && ownerNode.Alive && !ownerNode.Draining {
			s.PeerRPCs++
			if s.RPCBlocked[[2]int{caller.ID, ownerNode.ID}] {
				return nil, ErrDeliveryRetry
			}
			return ownerNode, nil
		}
		if !s.canTakeover(m.Owner) {
			return nil, ErrOwnerDead
		}
	} else if m.Owner == caller.ID {
		return caller, nil
	}
	m.Owner = caller.ID
	m.Transition++
	b, _ := json.Marshal(m)
	_, applied, err := s.Store.PutIfMatch(caller.ID, s.NowMs, k.LeaderKey(), string(b), ver)
	if err != nil || !applied {
		return nil, ErrDeliveryRetry
	}
	caller.LocalAlarm[k] = hint
	return caller, nil
}

func (s *Sim) handlerDurationMs(target *Node, ns string) int64 {
	durMs := max(s.NSConfig[ns].HandlerDurMs, 1)
	if target.Cfg.OverloadThreshold > 0 && target.InFlight > target.Cfg.OverloadThreshold/2 {
		extra := float64(target.InFlight-target.Cfg.OverloadThreshold/2) / float64(target.Cfg.OverloadThreshold)
		durMs += int64(float64(durMs) * 4.0 * extra)
	}
	return durMs
}

func (s *Sim) completeDelivery(target *Node, k ActorKey, h ParsedHint, hint string, startMs, execStartMs int64, attempt int, onDone func(float64, error)) {
	if target.Alive {
		target.InFlight = max(0, target.InFlight-1)
	}
	if s.actorInFlight[k] == hint {
		delete(s.actorInFlight, k)
	}
	if !target.Alive {
		onDone(float64(s.NowMs-startMs), ErrNodeCut)
		return
	}
	raw, curVer, err := s.Store.Get(target.ID, s.NowMs, k.LeaderKey())
	if err != nil {
		onDone(float64(s.NowMs-startMs), err)
		return
	}
	var cur LeaderManifest
	_ = json.Unmarshal([]byte(raw), &cur)
	if cur.Deleted || cur.Alarm != hint || cur.Owner != target.ID {
		onDone(float64(s.NowMs-startMs), nil)
		return
	}
	if rem := s.actorFailLeft[k]; rem > 0 {
		s.actorFailLeft[k] = rem - 1
		err = s.commitRetryOrExhaust(target, k, h, hint, cur, curVer)
		onDone(float64(s.NowMs-startMs), err)
		return
	}
	cur.Alarm = ""
	cur.AlarmAtMs = 0
	cur.RetryCount = 0
	cur.Transition++
	b, _ := json.Marshal(cur)
	_, applied, perr := s.Store.PutIfMatch(target.ID, s.NowMs, k.LeaderKey(), string(b), curVer)
	if perr != nil || !applied {
		onDone(float64(s.NowMs-startMs), ErrDeliveryRetry)
		return
	}
	delete(target.LocalAlarm, k)
	delete(s.expectedHints, hint)
	s.committedHints[hint] = true
	s.Deliveries = append(s.Deliveries, DeliveryRecord{
		Actor:       k,
		Hint:        hint,
		ScheduledAt: s.scheduledAt[hint],
		DueMs:       h.DueMs,
		StartedMs:   execStartMs,
		LagMs:       max(execStartMs-h.DueMs, 0),
		Attempt:     attempt,
	})
	target.Algo.OnAlarmReplaced(target, hint, "", 0)
	onDone(float64(s.NowMs-startMs), nil)
}

func (s *Sim) commitRetryOrExhaust(target *Node, k ActorKey, h ParsedHint, hint string, cur LeaderManifest, curVer int64) error {
	if cur.RetryCount >= 6 {
		cur.Alarm = ""
		cur.AlarmAtMs = 0
		cur.RetryCount = 0
		cur.Transition++
		b, _ := json.Marshal(cur)
		_, _, _ = s.Store.PutIfMatch(target.ID, s.NowMs, k.LeaderKey(), string(b), curVer)
		delete(target.LocalAlarm, k)
		delete(s.expectedHints, hint)
		target.Algo.OnAlarmReplaced(target, hint, "", 0)
		return nil
	}
	waitMs := int64(2000 << cur.RetryCount)
	nextDue := s.NowMs + waitMs
	nextHint := s.formatHint(target, h.Shard, nextDue, h.NS, h.ActorID, cur.Generation)
	_, _, _ = s.Store.PutIfAbsent(target.ID, s.NowMs, nextHint, fmt.Sprintf("%d", cur.Transition))
	cur.Alarm = nextHint
	cur.AlarmAtMs = nextDue
	cur.RetryCount++
	cur.Transition++
	b, _ := json.Marshal(cur)
	_, applied, perr := s.Store.PutIfMatch(target.ID, s.NowMs, k.LeaderKey(), string(b), curVer)
	if perr != nil || !applied {
		return ErrDeliveryRetry
	}
	target.LocalAlarm[k] = nextHint
	delete(s.expectedHints, hint)
	s.expectedHints[nextHint] = nextDue
	s.scheduledAt[nextHint] = s.NowMs
	target.Algo.OnAlarmReplaced(target, hint, nextHint, nextDue)
	return nil
}

// SendNotify simulates a lightweight peer gRPC NotifyDue(shard, dueMs) call.
func (s *Sim) SendNotify(fromNode *Node, targetNodeID int, shard int, earliestDueMs int64) bool {
	if targetNodeID == fromNode.ID {
		return fromNode.Algo.OnReceiveNotify(fromNode, shard, earliestDueMs)
	}
	s.PeerRPCs++
	s.OverflowSignals++
	if s.RPCBlocked[[2]int{fromNode.ID, targetNodeID}] {
		return false
	}
	target := s.Nodes[targetNodeID]
	if target == nil || !target.Alive || target.Draining {
		return false
	}
	return target.Algo.OnReceiveNotify(target, shard, earliestDueMs)
}

// SendPushHint simulates a write-through peer gRPC PushHint(hint, dueMs) call (Approach A2).
func (s *Sim) SendPushHint(fromNode *Node, targetNodeID int, hint string, dueMs int64) bool {
	if targetNodeID == fromNode.ID {
		return fromNode.Algo.OnReceivePushHint(fromNode, hint, dueMs)
	}
	s.PeerRPCs++
	if s.RPCBlocked[[2]int{fromNode.ID, targetNodeID}] {
		return false
	}
	target := s.Nodes[targetNodeID]
	if target == nil || !target.Alive || target.Draining {
		return false
	}
	return target.Algo.OnReceivePushHint(target, hint, dueMs)
}

// Metrics computes summary statistics for the simulation run.
func (s *Sim) Metrics(workload string, durationMs int64) SimMetrics {
	st := s.Store.Stats()
	scale30d := float64(30*24*3600_000) / float64(max(durationMs, 1))
	missed := int64(0)
	for _, due := range s.expectedHints {
		if due <= s.NowMs {
			missed++
		}
	}
	lags := make([]float64, 0, len(s.Deliveries))
	byNS := make(map[string][]float64)
	for _, d := range s.Deliveries {
		f := float64(d.LagMs)
		lags = append(lags, f)
		byNS[d.Actor.NS] = append(byNS[d.Actor.NS], f)
	}
	slices.Sort(lags)
	nsP99 := make(map[string]float64, len(byNS))
	for ns, arr := range byNS {
		slices.Sort(arr)
		nsP99[ns] = percentile(arr, 0.99)
	}
	hintPrefix := "meta/alarms/"
	if s.Algo.UsesTimeFirstKeys() {
		hintPrefix = "meta/alarms_tf/"
	}
	return SimMetrics{
		Algo:               s.Algo.Name(),
		Workload:           workload,
		SimDurationMs:      durationMs,
		Store:              st,
		R2MonthlyUSD:       st.R2CostUSD(scale30d),
		S3MonthlyUSD:       st.S3CostUSD(scale30d),
		ScheduledAlarms:    s.ScheduledTotal,
		ExpectedDeliveries: int64(len(s.Deliveries)) + missed,
		DeliveredAlarms:    int64(len(s.Deliveries)),
		MissedAlarms:       missed,
		DuplicateRuns:      s.DuplicateRuns,
		StaleChecks:        s.StaleChecks,
		OverloadErrors:     s.OverloadErrors,
		PeerRPCs:           s.PeerRPCs,
		OverflowSignals:    s.OverflowSignals,
		LagP50Ms:           percentile(lags, 0.50),
		LagP95Ms:           percentile(lags, 0.95),
		LagP99Ms:           percentile(lags, 0.99),
		LagMaxMs:           percentile(lags, 1.00),
		NSLagP99Ms:         nsP99,
		PeakTimerBytes:     s.PeakTimerBytes,
		MaxGoroutines:      s.MaxGoroutines,
		RemainingHints:     s.Store.HintCount(hintPrefix),
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	idx = max(0, min(idx, len(sorted)-1))
	return sorted[idx]
}

// FmtMs formats milliseconds cleanly for benchmark output tables.
func FmtMs(ms float64) string {
	if ms >= 1000 {
		return fmt.Sprintf("%.2fs", ms/1000)
	}
	return fmt.Sprintf("%.0fms", ms)
}

var _ = time.Second
