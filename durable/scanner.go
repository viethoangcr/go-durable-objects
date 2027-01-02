package durable

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

const (
	alarmScanInterval  = 5 * time.Minute
	alarmHorizonMargin = 30 * time.Second
	// alarmHorizon is the legacy writer horizon (5m30s); new nodes cache up to
	// alarmMaxHorizon (60m) and clamp scan intervals whenever a legacy peer is present.
	alarmHorizon             = alarmScanInterval + alarmHorizonMargin
	alarmMinHorizon          = 15 * time.Second
	alarmMaxHorizon          = time.Hour
	alarmListPageMax         = 1000
	alarmOverflowBatchDelay  = 250 * time.Millisecond
	alarmOverflowUrgentDelay = 10 * time.Millisecond
	alarmSentinelRetryDelay  = 2 * time.Second
	alarmNotifyCooldown      = 2 * time.Second
	// shardRetryDelay is the wait after a failed read, and between ownership checks.
	shardRetryDelay = 5 * time.Second
)

// gcRouter spreads the deletion of old objects over the nodes.
type gcRouter interface {
	// OwnsAlarmShard reports whether this node follows the alarm hints and cleanup
	// reminders of a shard.
	OwnsAlarmShard(int) bool
	// OwnsGC reports whether this is the node that collects what no actor owns.
	OwnsGC() bool
}

// shardOwner spreads the work on the 16 lists over the nodes.
type shardOwner interface {
	OwnsAlarmShard(int) bool
	// MembersChanged returns a channel that closes when a node joins, drains or is gone.
	MembersChanged() <-chan struct{}
}

// adaptiveShardOwner is an optional extension of shardOwner that enables
// join-delta rescans, single-node exact sleep, and rolling-upgrade horizon clamping.
type adaptiveShardOwner interface {
	shardOwner
	AlarmMembers() (changed <-chan struct{}, peerCount int, minHorizon time.Duration, departureSeq uint64)
}

// alarmRouter separates advisory shard placement from the actor's fenced
// delivery. Dispatch must preserve the exact hint across the peer hop.
type alarmRouter interface {
	gcRouter
	shardOwner
	DispatchAlarm(context.Context, actor.Key, string) error
}

// shardNotifier is an optional extension of alarmRouter for coalesced overflow
// notifications to the shard owner.
type shardNotifier interface {
	NotifyShard(ctx context.Context, shard int, earliestDue time.Time) error
}

// shardState holds per-shard adaptive scanning state protected by alarmScanner.mu.
type shardState struct {
	horizon         time.Duration
	nextKnown       time.Time // earliest hint seen beyond horizon (or at cap)
	localUncached   time.Time // earliest locally written hint beyond writer horizon (single-node)
	notifyDue       time.Time // earliest external/overflow notification deadline
	overflowDue     time.Time // earliest un-ACKed locally shed alarm (sentinel)
	sentinelRunning bool
	lastScan        time.Time
	cursorKey       string    // highest hint key admitted in current cursor epoch
	cursorMaxDue    time.Time // due time of cursorKey
	cursorResetAt   time.Time // hourly full-scan safety reset
	legacyPeers     bool      // true when cluster includes pre-upgrade 5m30s peer
	capped          bool
	refillNow       bool
	wake            chan struct{}
}

type alarmScanner struct {
	mu     sync.Mutex
	shards [store.AlarmShards]shardState
	wg     sync.WaitGroup
}

func (s *alarmScanner) init() {
	for i := range s.shards {
		s.shards[i] = shardState{
			horizon: alarmMaxHorizon,
			wake:    make(chan struct{}, 1),
		}
	}
}

func (s *alarmScanner) signal(shard int) {
	if ch := s.shards[shard].wake; ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (s *alarmScanner) noteLocalUncached(shard int, due time.Time) {
	if shard < 0 || shard >= store.AlarmShards {
		return
	}
	s.mu.Lock()
	st := &s.shards[shard]
	if st.localUncached.IsZero() || due.Before(st.localUncached) {
		st.localUncached = due
		s.mu.Unlock()
		s.signal(shard)
		return
	}
	s.mu.Unlock()
}

func (s *alarmScanner) noteNotify(shard int, due time.Time) {
	if shard < 0 || shard >= store.AlarmShards || due.IsZero() {
		return
	}
	s.mu.Lock()
	st := &s.shards[shard]
	if st.cursorKey != "" && !due.After(st.cursorMaxDue) {
		st.cursorKey = ""
		st.cursorMaxDue = time.Time{}
	}
	// Ignore redundant notifications already covered by a capped shard's nextKnown watermark.
	if st.capped && !st.nextKnown.IsZero() && !due.Before(st.nextKnown) {
		s.mu.Unlock()
		return
	}
	if st.notifyDue.IsZero() || due.Before(st.notifyDue) {
		st.notifyDue = due
		s.mu.Unlock()
		s.signal(shard)
		return
	}
	s.mu.Unlock()
}

// noteOverflow records a locally shed/evicted alarm and launches a coalesced
// 250ms-debounced sentinel to notify the shard owner. If the shard owner cannot
// be reached (asymmetric partition), the sentinel retries and falls back to
// scanning the shard locally before the alarm falls due.
func (s *alarmScanner) noteOverflow(
	ctx context.Context,
	shard int,
	due time.Time,
	notify func(context.Context, int, time.Time) error,
	fallbackScan func(context.Context, int) error,
) {
	if shard < 0 || shard >= store.AlarmShards || ctx.Err() != nil {
		return
	}
	s.mu.Lock()
	st := &s.shards[shard]
	if st.overflowDue.IsZero() || due.Before(st.overflowDue) {
		st.overflowDue = due
	}
	if st.sentinelRunning {
		s.mu.Unlock()
		return
	}
	st.sentinelRunning = true
	s.mu.Unlock()

	delay := alarmOverflowBatchDelay
	if time.Until(due) < 5*time.Second {
		delay = alarmOverflowUrgentDelay
	}
	s.wg.Go(func() {
		s.runSentinel(ctx, shard, delay, notify, fallbackScan)
	})
}

func (s *alarmScanner) runSentinel(
	ctx context.Context,
	shard int,
	initialDelay time.Duration,
	notify func(context.Context, int, time.Time) error,
	fallbackScan func(context.Context, int) error,
) {
	wait := initialDelay
	for {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			s.clearSentinel(shard, true)
			return
		case <-timer.C:
		}
		s.mu.Lock()
		due := s.shards[shard].overflowDue
		if due.IsZero() {
			s.shards[shard].sentinelRunning = false
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()

		callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := notify(callCtx, shard, due)
		cancel()
		if err == nil {
			if s.finishSentinelIfCovered(shard, due) {
				return
			}
			wait = alarmOverflowBatchDelay
			continue
		}
		// Persistent asymmetric partition fallback: scan shard locally once due approaches!
		if !time.Now().Before(due.Add(-alarmHorizonMargin)) {
			s.mu.Lock()
			s.shards[shard].overflowDue = time.Time{}
			s.mu.Unlock()
			_ = fallbackScan(ctx, shard)
			if s.finishSentinelIfEmpty(shard) {
				return
			}
		}
		wait = alarmSentinelRetryDelay
	}
}

func (s *alarmScanner) clearSentinel(shard int, clearDue bool) {
	s.mu.Lock()
	if clearDue {
		s.shards[shard].overflowDue = time.Time{}
	}
	s.shards[shard].sentinelRunning = false
	s.mu.Unlock()
}

func (s *alarmScanner) finishSentinelIfCovered(shard int, coveredDue time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := &s.shards[shard]
	if st.overflowDue.IsZero() || !st.overflowDue.Before(coveredDue) {
		st.overflowDue = time.Time{}
		st.sentinelRunning = false
		return true
	}
	return false
}

func (s *alarmScanner) finishSentinelIfEmpty(shard int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shards[shard].overflowDue.IsZero() {
		s.shards[shard].sentinelRunning = false
		return true
	}
	return false
}

func (s *alarmScanner) resetCursor(shard int) {
	s.mu.Lock()
	s.shards[shard].cursorKey = ""
	s.shards[shard].cursorMaxDue = time.Time{}
	s.mu.Unlock()
}

func (s *alarmScanner) wakeCapped() {
	s.mu.Lock()
	var wake [store.AlarmShards]bool
	for i := range s.shards {
		if s.shards[i].capped {
			s.shards[i].capped = false
			s.shards[i].refillNow = true
			wake[i] = true
		}
	}
	s.mu.Unlock()
	for i, yes := range wake {
		if yes {
			s.signal(i)
		}
	}
}

// RunAlarms delivers due alarms to m until ctx is canceled or the lease is lost.
// Share the manager's immutable registry and stop before closing the manager.
func (p *Publisher) RunAlarms(ctx context.Context, m *actor.Manager, registry actor.Registry) {
	p.runAlarms(ctx, m, registry, nil)
}

// runAlarms delivers through router, or directly to m if it is nil.
func (p *Publisher) runAlarms(ctx context.Context, m *actor.Manager, registry actor.Registry, router alarmRouter) {
	if router != nil {
		p.setGCRouter(router)
	}
	names := make(map[string]string)
	for name, def := range registry {
		if def.Alarm != nil {
			names[store.NamespaceHash(name)] = name
		}
	}
	if len(names) == 0 {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-p.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	dispatch := func(ctx context.Context, key actor.Key, hint string) error {
		return m.Cluster(seal.Token{}).TriggerAlarm(ctx, key, 0, hint)
	}
	if router != nil {
		dispatch = router.DispatchAlarm
	}
	writerHorizon := alarmMaxHorizon
	if p.Self().AlarmHorizonSec == 0 {
		writerHorizon = alarmHorizon
	}
	p.alarms.horizon = writerHorizon
	p.alarms.onDrainLow = p.alarmScan.wakeCapped
	notify := func(_ context.Context, shard int, due time.Time) error {
		p.alarmScan.noteNotify(shard, due)
		return nil
	}
	if n, ok := router.(shardNotifier); ok {
		notify = n.NotifyShard
	}
	scanOne := func(ctx context.Context, shard int) error {
		ctx, done := p.tel.Start(ctx, "alarm.scan")
		err := p.scanAlarms(ctx, shard, names)
		done(err)
		return err
	}
	p.alarms.onOverflow = func(shard int, due time.Time) {
		p.alarmScan.noteOverflow(ctx, shard, due, notify, scanOne)
	}
	p.alarms.start(names, func(hint string) error { return p.deliverAlarm(ctx, names, hint, dispatch) })
	defer func() {
		cancel()
		p.alarmScan.wg.Wait()
		p.alarms.stop()
	}()
	p.readShards(ctx, router, scanOne)
}

func memberInfo(owner shardOwner) (changed <-chan struct{}, singleNode bool, minHorizon time.Duration, depSeq uint64) {
	if owner == nil {
		return nil, true, alarmMaxHorizon, 0
	}
	if ao, ok := owner.(adaptiveShardOwner); ok {
		ch, count, mh, seq := ao.AlarmMembers()
		return ch, count <= 1, mh, seq
	}
	return owner.MembersChanged(), false, alarmHorizon, 0
}

// readShards reads each list that this node owns now, adapting its interval to
// density and peer capabilities: single-node clusters sleep until the next known
// alarm (0 idle LISTs), multi-node clusters scale up to 59m30s (clamped to 5m
// whenever a legacy peer is present), pure joins scan only newly acquired shards,
// and peer departures rescan all owned shards immediately.
func (p *Publisher) readShards(ctx context.Context, owner shardOwner, read func(ctx context.Context, shard int) error) {
	var group sync.WaitGroup
	for shard := range store.AlarmShards {
		group.Go(func() { p.runShardLoop(ctx, owner, shard, read) })
	}
	group.Wait()
}

func (p *Publisher) runShardLoop(ctx context.Context, owner shardOwner, shard int, read func(ctx context.Context, shard int) error) {
	var (
		wasOwner    bool
		wasSingle   bool
		lastDepSeq  uint64
		lastHorizon time.Duration
		nextScanAt  time.Time // zero means scan immediately on next iteration
		parked      bool
	)
	for ctx.Err() == nil {
		changed, singleNode, minHorizon, depSeq := memberInfo(owner)
		isOwner := p.Ready() && (owner == nil || owner.OwnsAlarmShard(shard))
		_, hasAdaptive := owner.(adaptiveShardOwner)
		if owner == nil {
			hasAdaptive = true
		}

		// Decide whether we must scan now or continue waiting until nextScanAt.
		mustScan := nextScanAt.IsZero() || !time.Now().Before(nextScanAt)
		if isOwner && (!wasOwner || depSeq != lastDepSeq || (wasSingle && !singleNode)) {
			mustScan = true
			p.alarmScan.resetCursor(shard)
		}
		if isOwner && !hasAdaptive && changed != nil && nextScanAt.After(time.Now()) {
			// Legacy shardOwner without departure distinction: preserve immediate rescan.
			mustScan = true
		}
		if isOwner && minHorizon < lastHorizon && !nextScanAt.IsZero() {
			if clamp := time.Now().Add(max(minHorizon-alarmHorizonMargin, shardRetryDelay)); clamp.Before(nextScanAt) {
				nextScanAt = clamp
				if !time.Now().Before(nextScanAt) {
					mustScan = true
				}
			}
		}
		wasOwner, wasSingle, lastDepSeq, lastHorizon = isOwner, singleNode, depSeq, minHorizon

		if !isOwner {
			parked = false
			nextScanAt = time.Time{}
			wait := shardRetryDelay
			if hasAdaptive && p.Ready() {
				// Non-owner wakes immediately via <-changed; long fallback guards missed signals.
				wait = alarmScanInterval
			}
			p.waitShard(ctx, shard, changed, wait, false)
			continue
		}

		if mustScan {
			p.alarmScan.mu.Lock()
			st := &p.alarmScan.shards[shard]
			st.legacyPeers = minHorizon <= alarmHorizon
			if st.legacyPeers {
				st.cursorKey = ""
				st.cursorMaxDue = time.Time{}
			}
			if minHorizon > 0 && st.horizon > minHorizon {
				st.horizon = minHorizon
			}
			p.alarmScan.mu.Unlock()

			err := read(ctx, shard)
			nextScanAt, parked = p.nextShardDeadline(shard, singleNode, minHorizon, err)
		}

		if parked {
			p.waitShard(ctx, shard, changed, 0, true)
			// Recompute deadline in case noteLocalUncached or wakeCapped fired.
			if dl, ok := p.earlierWakeDeadline(shard); ok {
				nextScanAt, parked = dl, false
			}
			continue
		}

		wait := time.Until(nextScanAt)
		if wait <= 0 {
			continue
		}
		if woken := p.waitShard(ctx, shard, changed, wait, false); woken {
			if dl, ok := p.earlierWakeDeadline(shard); ok && dl.Before(nextScanAt) {
				nextScanAt = dl
			}
		}
	}
}

func (p *Publisher) nextShardDeadline(shard int, singleNode bool, minHorizon time.Duration, err error) (time.Time, bool) {
	now := time.Now()
	p.alarmScan.mu.Lock()
	defer p.alarmScan.mu.Unlock()
	st := &p.alarmScan.shards[shard]

	if err != nil {
		if errors.Is(err, errTooManyAlarms) {
			st.capped = true
			if !st.nextKnown.IsZero() {
				wait := max(st.nextKnown.Sub(now)-5*time.Second, shardRetryDelay)
				return now.Add(min(wait, alarmScanInterval)), false
			}
		}
		return now.Add(shardRetryDelay), false
	}

	if singleNode {
		nextDue := earliestTime(st.nextKnown, st.localUncached)
		if nextDue.IsZero() {
			return time.Time{}, true // parked: 0 idle LISTs until local write or peer join!
		}
		wait := max(nextDue.Sub(now)-alarmHorizonMargin, time.Second)
		return now.Add(wait), false
	}

	maxInterval := max(min(st.horizon, minHorizon)-alarmHorizonMargin, shardRetryDelay)
	wait := maxInterval
	if !st.nextKnown.IsZero() {
		if until := max(st.nextKnown.Sub(now)-alarmHorizonMargin, time.Second); until < wait {
			wait = until
		}
	}
	if !st.notifyDue.IsZero() {
		if until := max(st.notifyDue.Sub(now)-alarmHorizonMargin, 200*time.Millisecond); until < wait {
			wait = until
		}
	}
	return now.Add(wait), false
}

func (p *Publisher) earlierWakeDeadline(shard int) (time.Time, bool) {
	now := time.Now()
	p.alarmScan.mu.Lock()
	defer p.alarmScan.mu.Unlock()
	st := &p.alarmScan.shards[shard]
	if st.refillNow {
		st.refillNow = false
		return now, true
	}
	var earliest time.Time
	if !st.localUncached.IsZero() {
		earliest = earliestTime(earliest, st.localUncached.Add(-alarmHorizonMargin))
	}
	if !st.notifyDue.IsZero() {
		earliest = earliestTime(earliest, st.notifyDue.Add(-alarmHorizonMargin))
	}
	if earliest.IsZero() {
		return time.Time{}, false
	}
	minTarget := now
	if !st.lastScan.IsZero() && st.lastScan.Add(alarmNotifyCooldown).After(minTarget) {
		minTarget = st.lastScan.Add(alarmNotifyCooldown)
	}
	if earliest.Before(minTarget) {
		return minTarget, true
	}
	return earliest, true
}

func (p *Publisher) waitShard(ctx context.Context, shard int, changed <-chan struct{}, wait time.Duration, parked bool) (wakeHit bool) {
	wake := p.alarmScan.shards[shard].wake
	if parked {
		select {
		case <-ctx.Done():
		case <-changed:
		case <-wake:
			return true
		}
		return false
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-changed:
	case <-wake:
		return true
	case <-timer.C:
	}
	return false
}

func earliestTime(a, b time.Time) time.Time {
	if a.IsZero() {
		return b
	}
	if b.IsZero() || a.Before(b) {
		return a
	}
	return b
}

var errTooManyAlarms = errors.New("too many alarms are due soon; some will be late")

// scanAlarms sets timers for the alarms of a list that are due within the shard's
// adaptive horizon. The keys sort by time, so it reads only the beginning.
func (p *Publisher) scanAlarms(ctx context.Context, shard int, names map[string]string) error {
	now := time.Now()
	cw, hasCursor := p.data.(store.CursorWalker)
	p.alarmScan.mu.Lock()
	st := &p.alarmScan.shards[shard]
	horizon := st.horizon
	if horizon <= 0 {
		horizon = alarmHorizon
	}
	st.lastScan = now
	var startAfter string
	useCursor := hasCursor && !st.legacyPeers
	if useCursor {
		if !now.Before(st.cursorResetAt) {
			st.cursorKey = ""
			st.cursorMaxDue = time.Time{}
			st.cursorResetAt = now.Add(alarmMaxHorizon)
		}
		startAfter = st.cursorKey
	}
	p.alarmScan.mu.Unlock()

	cutoff := now.Add(horizon)
	unhandled := 0
	scanned := 0
	var nextKnown time.Time
	var lastAdmittedKey string
	var lastAdmittedDue time.Time
	var hitCap bool

	walkCtx := telemetry.WithPurpose(ctx, "alarm")
	prefix := store.AlarmShardPrefix(shard)
	visit := func(item store.ObjectMeta) error {
		scanned++
		h, ok := store.ParseHint(item.Key)
		switch {
		case !ok:
		case h.Due().After(cutoff):
			nextKnown = h.Due()
			return store.ErrStopWalk
		case names[h.NamespaceHash] == "":
			if !h.Due().After(now) {
				unhandled++
			}
		default:
			admitted, _ := p.alarms.setWithHorizon(item.Key, horizon)
			if !admitted {
				hitCap = true
				nextKnown = h.Due()
				return errTooManyAlarms
			}
			lastAdmittedKey = item.Key
			lastAdmittedDue = h.Due()
		}
		return ctx.Err()
	}
	var err error
	if useCursor && startAfter != "" {
		err = cw.WalkFrom(walkCtx, prefix, startAfter, visit)
	} else {
		err = p.data.Walk(walkCtx, prefix, visit)
	}
	if unhandled > 0 {
		p.tel.Log().Warn("due alarms belong to namespaces without an alarm handler", "shard", shard, "alarms", unhandled)
	}
	if errors.Is(err, errTooManyAlarms) {
		p.tel.Log().Warn(err.Error(), "shard", shard)
	}

	p.alarmScan.mu.Lock()
	st = &p.alarmScan.shards[shard]
	if err == nil || errors.Is(err, errTooManyAlarms) {
		st.nextKnown = nextKnown
		if !hitCap {
			st.capped = false
			if !st.localUncached.IsZero() && !st.localUncached.After(cutoff) {
				st.localUncached = time.Time{}
			}
			if !st.notifyDue.IsZero() && !st.notifyDue.After(cutoff) {
				st.notifyDue = time.Time{}
			}
		}
		if useCursor && unhandled == 0 && lastAdmittedKey != "" && lastAdmittedKey > st.cursorKey {
			st.cursorKey = lastAdmittedKey
			st.cursorMaxDue = lastAdmittedDue
		}
		// AIMD horizon adaptation: halve on multi-page or high heap pressure; grow +5m when sparse.
		util := p.alarms.utilization()
		switch {
		case hitCap || scanned > alarmListPageMax || util > 0.75:
			st.horizon = max(alarmMinHorizon, st.horizon/2)
		case scanned <= alarmListPageMax && util < 0.50:
			st.horizon = min(alarmMaxHorizon, st.horizon+alarmScanInterval)
		}
	}
	p.alarmScan.mu.Unlock()
	return err
}
