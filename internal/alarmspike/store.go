package alarmspike

import (
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// Storage sharding, pagination, and cloud list-price constants.
const (
	AlarmShards = 16
	ListPageMax = 1000 // S3 ListObjectsV2 / R2 max keys per LIST request

	// R2ClassAPerM and related constants model list pricing (USD per million ops).
	R2ClassAPerM = 4.50 // PUT, LIST
	R2ClassBPerM = 0.36 // GET
	S3ClassAPerM = 5.00 // PUT, LIST
	S3ClassBPerM = 0.40 // GET
)

// Sentinel errors returned by SimStore.
var (
	ErrNotFound       = errors.New("not found")
	ErrConflict       = errors.New("precondition failed")
	ErrOutcomeUnknown = errors.New("outcome unknown")
	ErrThrottled      = errors.New("storage throttled (503)")
	ErrStopWalk       = errors.New("stop walk")
	ErrNodeCut        = errors.New("node network cut")
)

// StoreStats tracks exact object storage operations for cost & efficiency measurement.
type StoreStats struct {
	ListOps         int64
	ListKeysScanned int64
	PutOps          int64
	GetOps          int64
	DeleteOps       int64
}

// R2CostUSD extrapolates Cloudflare R2 request cost over 30 days.
func (s StoreStats) R2CostUSD(scaleTo30Days float64) float64 {
	classA := float64(s.ListOps+s.PutOps) * scaleTo30Days
	classB := float64(s.GetOps) * scaleTo30Days
	return (classA*R2ClassAPerM + classB*R2ClassBPerM) / 1e6
}

// S3CostUSD extrapolates Amazon S3 request cost over 30 days.
func (s StoreStats) S3CostUSD(scaleTo30Days float64) float64 {
	classA := float64(s.ListOps+s.PutOps) * scaleTo30Days
	classB := float64(s.GetOps) * scaleTo30Days
	return (classA*S3ClassAPerM + classB*S3ClassBPerM) / 1e6
}

type storedObject struct {
	body    string
	version int64
	modMs   int64
}

// SimStore models a strongly consistent conditional object store with exact
// 1,000-key LIST pagination and fault injection.
type SimStore struct {
	objs  map[string]storedObject
	keys  []string // lazily sorted key cache for fast Walk / WalkFrom
	dirty bool
	seq   int64
	stats StoreStats

	// Fault injection
	ThrottleUntilMs int64 // return ErrThrottled on LIST/GET/PUT until this virtual time
	ThrottleList    bool
	FailNextList    map[string]int // prefix -> remaining failures
	CutNodes        map[int]bool   // nodeID -> network cut (crashed)
	LoseNextCAS     map[string]bool
	LoseCASApplies  bool // when LoseNextCAS fires, did the CAS actually land?
}

// NewSimStore returns an empty in-memory conditional object store.
func NewSimStore() *SimStore {
	return &SimStore{
		objs:         make(map[string]storedObject, 1024),
		FailNextList: make(map[string]int),
		CutNodes:     make(map[int]bool),
		LoseNextCAS:  make(map[string]bool),
	}
}

// Stats returns a snapshot of recorded storage operation counts.
func (s *SimStore) Stats() StoreStats { return s.stats }

func (s *SimStore) ensureSorted() {
	if !s.dirty {
		return
	}
	s.keys = s.keys[:0]
	for k := range s.objs {
		s.keys = append(s.keys, k)
	}
	slices.Sort(s.keys)
	s.dirty = false
}

func (s *SimStore) checkNode(nodeID int, nowMs int64, isList bool) error {
	if s.CutNodes[nodeID] {
		return ErrNodeCut
	}
	if s.ThrottleUntilMs > nowMs && (!isList || s.ThrottleList) {
		return ErrThrottled
	}
	return nil
}

// Get reads key and returns its body and version token.
func (s *SimStore) Get(nodeID int, nowMs int64, key string) (string, int64, error) {
	if err := s.checkNode(nodeID, nowMs, false); err != nil {
		return "", 0, err
	}
	s.stats.GetOps++
	obj, ok := s.objs[key]
	if !ok {
		return "", 0, ErrNotFound
	}
	return obj.body, obj.version, nil
}

// PutIfAbsent creates key only if it does not already exist.
func (s *SimStore) PutIfAbsent(nodeID int, nowMs int64, key, body string) (int64, bool, error) {
	if err := s.checkNode(nodeID, nowMs, false); err != nil {
		return 0, false, err
	}
	s.stats.PutOps++
	if _, exists := s.objs[key]; exists {
		return 0, false, nil
	}
	s.seq++
	s.objs[key] = storedObject{body: body, version: s.seq, modMs: nowMs}
	s.dirty = true
	return s.seq, true, nil
}

// PutIfMatch replaces key only when its current version equals expectedVer (0 = absent).
func (s *SimStore) PutIfMatch(nodeID int, nowMs int64, key, body string, expectedVer int64) (int64, bool, error) {
	if err := s.checkNode(nodeID, nowMs, false); err != nil {
		return 0, false, err
	}
	s.stats.PutOps++
	if s.LoseNextCAS[key] {
		delete(s.LoseNextCAS, key)
		if s.LoseCASApplies {
			cur, ok := s.objs[key]
			if (expectedVer == 0 && !ok) || (ok && cur.version == expectedVer) {
				s.seq++
				s.objs[key] = storedObject{body: body, version: s.seq, modMs: nowMs}
				s.dirty = true
			}
		}
		return 0, false, ErrOutcomeUnknown
	}
	cur, ok := s.objs[key]
	if expectedVer == 0 {
		if ok {
			return 0, false, nil
		}
	} else if !ok || cur.version != expectedVer {
		return 0, false, nil
	}
	s.seq++
	s.objs[key] = storedObject{body: body, version: s.seq, modMs: nowMs}
	s.dirty = true
	return s.seq, true, nil
}

// Delete removes key from the store.
func (s *SimStore) Delete(nodeID int, nowMs int64, key string) error {
	if s.CutNodes[nodeID] {
		return ErrNodeCut
	}
	s.stats.DeleteOps++
	if _, ok := s.objs[key]; ok {
		delete(s.objs, key)
		s.dirty = true
	}
	return nil
}

// Walk lists keys under prefix in lexicographical order, charging 1 LIST op per
// ListPageMax (1,000) keys (always at least 1 LIST op per Walk call).
func (s *SimStore) Walk(nodeID int, nowMs int64, prefix string, visit func(key string) error) (pages int, keys int, err error) {
	return s.WalkFrom(nodeID, nowMs, prefix, "", visit)
}

// WalkFrom lists keys under prefix strictly greater than startAfter (S3/R2 StartAfter).
func (s *SimStore) WalkFrom(nodeID int, nowMs int64, prefix, startAfter string, visit func(key string) error) (pages int, keys int, err error) {
	if err := s.checkNode(nodeID, nowMs, true); err != nil {
		return 0, 0, err
	}
	if n := s.FailNextList[prefix]; n > 0 {
		s.FailNextList[prefix] = n - 1
		s.stats.ListOps++
		return 1, 0, ErrThrottled
	}
	s.ensureSorted()
	start := prefix
	if startAfter > start {
		start = startAfter
	}
	idx := sort.SearchStrings(s.keys, start)
	if startAfter != "" && idx < len(s.keys) && s.keys[idx] == startAfter {
		idx++
	}
	// First LIST request is always charged even when prefix is empty.
	s.stats.ListOps++
	pages = 1
	inPage := 0
	for i := idx; i < len(s.keys); i++ {
		k := s.keys[i]
		if !strings.HasPrefix(k, prefix) {
			break
		}
		if inPage == ListPageMax {
			s.stats.ListOps++
			pages++
			inPage = 0
		}
		inPage++
		keys++
		s.stats.ListKeysScanned++
		if err := visit(k); err != nil {
			if errors.Is(err, ErrStopWalk) {
				return pages, keys, nil
			}
			return pages, keys, err
		}
	}
	return pages, keys, nil
}

// HintCount returns the current number of alarm hint objects in the store.
func (s *SimStore) HintCount(prefix string) int {
	n := 0
	for k := range s.objs {
		if strings.HasPrefix(k, prefix) {
			n++
		}
	}
	return n
}

// --- Key encoding matching internal/store/keys.go ---

// ActorShard returns the deterministic alarm shard index for (ns, actorID).
func ActorShard(ns, actorID string) int {
	h := fnv.New32a()
	h.Write([]byte(ns + "\x00" + actorID))
	return int(h.Sum32() % AlarmShards)
}

// AscUint64 formats n as length-prefixed lowercase hex so string order matches numeric order.
func AscUint64(n uint64) string {
	digits := strconv.FormatUint(n, 16)
	return fmt.Sprintf("%02x%s", len(digits), digits)
}

// ShardPrefix returns the object key prefix for one alarm shard.
func ShardPrefix(shard int) string {
	return fmt.Sprintf("meta/alarms/%02x/", shard)
}

// FormatHint matches godo's meta/alarms/{shard}/{asc(ms)}/{ns}/{id}/{gen}-{nonce}.
func FormatHint(shard int, dueMs int64, ns, actorID string, gen, nonce int64) string {
	return fmt.Sprintf("meta/alarms/%02x/%s/%s/%s/%d-%d", shard, AscUint64(uint64(dueMs)), ns, actorID, gen, nonce)
}

// FormatTimeFirstHint encodes keys as meta/alarms_tf/{asc(hour)}/{shard}/{asc(ms)}/{ns}/{id}/{gen}-{nonce}
// for Approach A4 (time-bucketed hierarchical prefix).
func FormatTimeFirstHint(shard int, dueMs int64, ns, actorID string, gen, nonce int64) string {
	hourBucket := uint64(dueMs / 3600_000)
	return fmt.Sprintf("meta/alarms_tf/%s/%02x/%s/%s/%s/%d-%d",
		AscUint64(hourBucket), shard, AscUint64(uint64(dueMs)), ns, actorID, gen, nonce)
}

// ParsedHint is a decoded alarm hint key.
type ParsedHint struct {
	Shard      int
	DueMs      int64
	NS         string
	ActorID    string
	Gen        int64
	Nonce      int64
	TimeFirst  bool
	HourBucket uint64
}

// ParseHint decodes either the standard 16-shard key or the A4 time-first key format.
func ParseHint(key string) (ParsedHint, bool) {
	p := strings.Split(key, "/")
	if len(p) == 7 && p[0] == "meta" && p[1] == "alarms" {
		shard, err1 := strconv.ParseUint(p[2], 16, 8)
		if err1 != nil || shard >= AlarmShards || len(p[3]) < 3 {
			return ParsedHint{}, false
		}
		ms, err2 := strconv.ParseUint(p[3][2:], 16, 63)
		gStr, nStr, ok := strings.Cut(p[6], "-")
		g, err3 := strconv.ParseInt(gStr, 10, 64)
		n, err4 := strconv.ParseInt(nStr, 10, 64)
		if err2 != nil || !ok || err3 != nil || err4 != nil {
			return ParsedHint{}, false
		}
		return ParsedHint{Shard: int(shard), DueMs: int64(ms), NS: p[4], ActorID: p[5], Gen: g, Nonce: n}, true
	}
	if len(p) == 8 && p[0] == "meta" && p[1] == "alarms_tf" {
		if len(p[2]) < 3 || len(p[4]) < 3 {
			return ParsedHint{}, false
		}
		hb, err0 := strconv.ParseUint(p[2][2:], 16, 63)
		shard, err1 := strconv.ParseUint(p[3], 16, 8)
		ms, err2 := strconv.ParseUint(p[4][2:], 16, 63)
		gStr, nStr, ok := strings.Cut(p[7], "-")
		g, err3 := strconv.ParseInt(gStr, 10, 64)
		n, err4 := strconv.ParseInt(nStr, 10, 64)
		if err0 != nil || err1 != nil || shard >= AlarmShards || err2 != nil || !ok || err3 != nil || err4 != nil {
			return ParsedHint{}, false
		}
		return ParsedHint{
			Shard: int(shard), DueMs: int64(ms), NS: p[5], ActorID: p[6],
			Gen: g, Nonce: n, TimeFirst: true, HourBucket: hb,
		}, true
	}
	return ParsedHint{}, false
}
