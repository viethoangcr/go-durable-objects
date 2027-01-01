package store

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"time"
)

// MaxAlarmShards is the number of alarm hint shards in the key layout. A
// deployment may use fewer.
const MaxAlarmShards = 16

// ID is a boot, generation or operation nonce, never a pod address.
type ID [16]byte

// NewID returns a random ID.
func NewID() (id ID) {
	rand.Read(id[:])
	return id
}

// String returns the ID as lowercase hex.
func (id ID) String() string { return hex.EncodeToString(id[:]) }

// MarshalText encodes the ID as lowercase hex.
func (id ID) MarshalText() ([]byte, error) { return []byte(id.String()), nil }

// UnmarshalText decodes the form written by MarshalText.
func (id *ID) UnmarshalText(text []byte) error {
	if len(text) != hex.EncodedLen(len(id)) {
		return errors.New("invalid ID length")
	}
	_, err := hex.Decode(id[:], text)
	return err
}

// NodeKey returns the key of a node heartbeat.
func NodeKey(node ID) string { return "meta/nodes/" + node.String() + ".json" }

// DeadNodeKey returns the key where GC archives the heartbeat of a boot that is long
// gone, outside the prefix that every node lists.
func DeadNodeKey(node ID) string { return "meta/dead/" + node.String() + ".json" }

// ActorKey keeps arbitrary actor IDs in a single, reversible path segment.
type ActorKey struct {
	path  string
	shard uint32
}

// NewActorKey requires the complete versioned bucket prefix. Reject an actor
// before claiming it if its longest possible snapshot key would exceed R2's
// 1024-byte limit. Returned keys remain relative to that prefix.
func NewActorKey(prefix, namespace, actorID string) (ActorKey, error) {
	if namespace == "" || actorID == "" {
		return ActorKey{}, errors.New("namespace and actor ID are required")
	}
	ns := NamespaceHash(namespace)
	k := ActorKey{path: ns + "/"}
	// desc(0) is the widest epoch/frame encoding. Snapshot also has the
	// longest directory name and both fixed-width generation and operation IDs.
	overhead := len(prefix) + len(k.Snapshot(ID{}, 0, 0, ID{}))
	if len(actorID) > 1024 || overhead+base64.RawURLEncoding.EncodedLen(len(actorID)) > 1024 {
		return ActorKey{}, errors.New("actor object key exceeds 1024 bytes")
	}
	k.path += base64.RawURLEncoding.EncodeToString([]byte(actorID))
	k.shard = actorShard(ns, actorID)
	return k, nil
}

// NamespaceHash returns the path segment that stands for a namespace.
func NamespaceHash(namespace string) string {
	sum := sha256.Sum256([]byte("go-do-ns-v1\x00" + namespace))
	return base64.RawURLEncoding.EncodeToString(sum[:16])
}

// SchemaKey names the migration history record of the namespace with this hash.
// It is not [Deletable].
func SchemaKey(namespaceHash string) string { return "meta/schemas/" + namespaceHash + ".json" }

// NamespaceHash returns the hash of the actor's namespace.
func (k ActorKey) NamespaceHash() string {
	hash, _, _ := strings.Cut(k.path, "/")
	return hash
}

// ParseLeader returns the actor of a manifest key.
func ParseLeader(key string) (ActorKey, bool) {
	p := strings.Split(key, "/")
	if len(p) != 5 || p[0] != "meta" || p[1] != "do" || p[4] != "leader.json" {
		return ActorKey{}, false
	}
	return parseActor(p[2], p[3])
}

// Hint returns the alarm hint key using all MaxAlarmShards shards.
func (k ActorKey) Hint(atMillis uint64, generation, nonce ID) string {
	return k.HintSharded(atMillis, generation, nonce, MaxAlarmShards)
}

// HintSharded returns the alarm hint key mapped into shards in [1, MaxAlarmShards].
func (k ActorKey) HintSharded(atMillis uint64, generation, nonce ID, shards int) string {
	return k.AlarmSharded(atMillis, shards) + "/" + generation.String() + "-" + nonce.String()
}

// AlarmHint is a parsed alarm hint key.
type AlarmHint struct {
	Actor             ActorKey
	NamespaceHash, ID string
	Generation        ID
	Millis            uint64
}

// ParseNodeKey returns the boot whose heartbeat has this key.
func ParseNodeKey(key string) (ID, bool) {
	raw, ok := strings.CutPrefix(strings.TrimSuffix(key, ".json"), "meta/nodes/")
	var id ID
	if !ok || id.UnmarshalText([]byte(raw)) != nil || key != NodeKey(id) {
		return ID{}, false
	}
	return id, true
}

// ProbePrefix holds the objects that Probe leaves behind at every boot.
const ProbePrefix = "meta/probes/"

// IsProbe reports whether key names an object that Probe writes.
func IsProbe(key string) bool {
	parts := strings.Split(strings.TrimPrefix(key, ProbePrefix), "/")
	if !strings.HasPrefix(key, ProbePrefix) || len(parts) != 2 && len(parts) != 3 || !validID(parts[0]) {
		return false
	}
	if len(parts) == 2 {
		return validID(parts[1])
	}
	id, ok := strings.CutPrefix(parts[1], "ord-")
	return ok && validID(id) && (parts[2] == "a" || parts[2] == "b")
}

func validID(s string) bool {
	var id ID
	return id.UnmarshalText([]byte(s)) == nil && s == id.String()
}

// ParseDrainNotice validates an advisory drain or cordon key under meta/nodes/.
// It never matches live .json heartbeats.
func ParseDrainNotice(key string) (ID, bool) {
	const prefix = "meta/nodes/"
	name, ok := strings.CutPrefix(key, prefix)
	if !ok {
		return ID{}, false
	}
	raw, suffix, _ := strings.Cut(name, ".")
	if suffix != "draining" && suffix != "cordoned" {
		return ID{}, false
	}
	var id ID
	if err := id.UnmarshalText([]byte(raw)); err != nil || raw != id.String() {
		return ID{}, false
	}
	return id, true
}

// ParseHint accepts only the exact form that HintSharded returns.
func ParseHint(key string) (AlarmHint, bool) {
	p := strings.Split(key, "/")
	if len(p) != 7 || p[0] != "meta" || p[1] != "alarms" || len(p[2]) != 2 || len(p[3]) < 3 {
		return AlarmHint{}, false
	}
	shard, err := strconv.ParseUint(p[2], 16, 8)
	if err != nil || shard >= MaxAlarmShards || fmt.Sprintf("%02x", shard) != p[2] {
		return AlarmHint{}, false
	}
	k, ok := parseActor(p[4], p[5])
	g, n, _ := strings.Cut(p[6], "-")
	var generation, nonce ID
	ms, err := strconv.ParseUint(p[3][2:], 16, 63)
	if !ok || err != nil || generation.UnmarshalText([]byte(g)) != nil || nonce.UnmarshalText([]byte(n)) != nil ||
		generation == (ID{}) || key != fmt.Sprintf("meta/alarms/%02x/%s/%s/%s-%s", shard, asc(ms), k.path, generation.String(), nonce.String()) {
		return AlarmHint{}, false
	}
	id, _ := base64.RawURLEncoding.DecodeString(p[5])
	return AlarmHint{k, p[4], string(id), generation, ms}, true
}

// MaxObjectBytes is the largest body that Get and the conditional writes accept
// for key. Snapshots above it are streamed with Open and PutSnapshot.
func MaxObjectBytes(key string) int64 {
	if strings.HasSuffix(key, ".ltx") || strings.HasSuffix(key, ".seg") {
		return MaxBatchBytes
	}
	if strings.HasSuffix(key, "/leader.json") {
		return 128 << 10
	}
	return 16 << 10
}

// IsSnapshot reports whether key names a snapshot body, which may be large.
func IsSnapshot(key string) bool {
	return strings.Contains(key, "/snapshot/") && strings.HasSuffix(key, ".ltx")
}

// Deletable reports whether key may ever be deleted: immutable actor data, an
// alarm hint, a cleanup reminder, a drain notice, a startup probe, or a node
// heartbeat once archived.
// Leader manifests and archived heartbeats may not.
func Deletable(key string) bool {
	_, hint := ParseHint(key)
	_, drain := ParseDrainNotice(key)
	_, node := ParseNodeKey(key)
	_, _, cleanup := ParseCleanup(key)
	return hint || cleanup || drain || node || IsProbe(key) || strings.HasPrefix(key, "data/do/")
}

func actorShard(ns, actorID string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(ns + actorID))
	return h.Sum32() % MaxAlarmShards
}

// Leader returns the key of the actor manifest.
func (k ActorKey) Leader() string { return "meta/do/" + k.path + "/leader.json" }

// Alarm returns the prefix of the alarm hints due at atMillis, using all
// MaxAlarmShards shards.
func (k ActorKey) Alarm(atMillis uint64) string {
	return k.AlarmSharded(atMillis, MaxAlarmShards)
}

// AlarmShardPrefix returns the LIST prefix for one alarm shard in [0, MaxAlarmShards).
func AlarmShardPrefix(shard int) string {
	return fmt.Sprintf("meta/alarms/%02x/", shard)
}

// AlarmSharded is Alarm mapped into shards in [1, MaxAlarmShards].
func (k ActorKey) AlarmSharded(atMillis uint64, shards int) string {
	s := k.shard
	if shards > 0 && shards < MaxAlarmShards {
		s = k.shard % uint32(shards)
	}
	return fmt.Sprintf("meta/alarms/%02x/%s/%s", s, asc(atMillis), k.path)
}

// CleanupPrefix holds the cleanup reminders of one shard in [0, MaxAlarmShards),
// the first due first.
func CleanupPrefix(shard int) string { return fmt.Sprintf("meta/cleanup/%02x/", shard) }

// Cleanup returns the key of the reminder to clean the actor at due, in seconds.
func (k ActorKey) Cleanup(due time.Time) string {
	return CleanupPrefix(int(k.shard)) + asc(uint64(due.Unix())) + "/" + k.path
}

// ParseCleanup accepts only the exact form that Cleanup returns.
func ParseCleanup(key string) (ActorKey, time.Time, bool) {
	p := strings.Split(key, "/")
	if len(p) != 6 || p[0] != "meta" || p[1] != "cleanup" || len(p[3]) < 3 {
		return ActorKey{}, time.Time{}, false
	}
	k, ok := parseActor(p[4], p[5])
	s, err := strconv.ParseUint(p[3][2:], 16, 63)
	due := time.Unix(int64(s), 0)
	return k, due, ok && err == nil && key == k.Cleanup(due)
}

// AllData returns the prefix of the immutable objects of every generation.
func (k ActorKey) AllData() string { return "data/do/" + k.path + "/" }

// DataPrefix isolates deletion and late uploads from a recreated actor.
func (k ActorKey) DataPrefix(generation ID) string {
	return k.AllData() + generation.String() + "/"
}

// Log returns the key of one published batch.
func (k ActorKey) Log(generation ID, epoch, seq uint64, operation ID) string {
	return k.DataPrefix(generation) + "log/" + desc(epoch) + "/" + asc(seq) + "-" + operation.String() + ".ltx"
}

// Snapshot returns the key of one compacted snapshot.
func (k ActorKey) Snapshot(generation ID, epoch, frame uint64, operation ID) string {
	return k.DataPrefix(generation) + "snapshot/" + desc(epoch) + "/" + desc(frame) + "-" + operation.String() + ".ltx"
}

// Segment returns the key for a single-object sealed journal segment (.seg).
func (k ActorKey) Segment(generation ID, epoch, endTXID uint64, operation ID) string {
	return k.DataPrefix(generation) + "seg/" + desc(epoch) + "/" + asc(endTXID) + "-" + operation.String() + ".seg"
}

func asc(n uint64) string {
	digits := strconv.FormatUint(n, 16)
	return fmt.Sprintf("%02x%s", len(digits), digits)
}

func desc(n uint64) string { return asc(^n) }

// DataKey is a canonical immutable object, never an arbitrary LIST prefix.
type DataKey struct {
	Actor       ActorKey
	Generation  ID
	Epoch, TXID uint64
	Snapshot    bool
	Segment     bool
	Extension   string
}

func parseActor(hash, encoded string) (ActorKey, bool) {
	ns, err := base64.RawURLEncoding.DecodeString(hash)
	if err != nil || len(ns) != 16 || base64.RawURLEncoding.EncodeToString(ns) != hash {
		return ActorKey{}, false
	}
	id, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || len(id) == 0 || base64.RawURLEncoding.EncodeToString(id) != encoded {
		return ActorKey{}, false
	}
	return ActorKey{path: hash + "/" + encoded, shard: actorShard(hash, string(id))}, true
}

// ParseDataKey accepts only canonical log, snapshot and segment keys.
func ParseDataKey(key string) (DataKey, bool) {
	p := strings.Split(key, "/")
	if len(p) != 8 || p[0] != "data" || p[1] != "do" || p[5] != "log" && p[5] != "snapshot" && p[5] != "seg" {
		return DataKey{}, false
	}
	actor, ok := parseActor(p[2], p[3])
	if !ok {
		return DataKey{}, false
	}
	d := DataKey{Actor: actor, Snapshot: p[5] == "snapshot", Segment: p[5] == "seg"}
	frame, tail, _ := strings.Cut(p[7], "-")
	op, ext, _ := strings.Cut(tail, ".")
	var operation ID
	if len(frame) < 3 || len(p[6]) < 3 || d.Generation.UnmarshalText([]byte(p[4])) != nil || operation.UnmarshalText([]byte(op)) != nil {
		return DataKey{}, false
	}
	epoch, err := strconv.ParseUint(p[6][2:], 16, 64)
	if err != nil {
		return DataKey{}, false
	}
	tx, err := strconv.ParseUint(frame[2:], 16, 64)
	if err != nil {
		return DataKey{}, false
	}
	d.Epoch, d.TXID, d.Extension = ^epoch, tx, ext
	var expected string
	switch {
	case d.Segment:
		expected = d.Actor.Segment(d.Generation, d.Epoch, tx, operation)
	case d.Snapshot:
		d.TXID = ^tx
		expected = d.Actor.Snapshot(d.Generation, d.Epoch, d.TXID, operation)
		if ext == "idx" || ext == "ack" {
			expected = strings.TrimSuffix(expected, "ltx") + ext
		}
	default:
		expected = d.Actor.Log(d.Generation, d.Epoch, tx, operation)
		// The v1 format wrote .json links. They remain in retired generations.
		if ext == "json" || ext == "ack" {
			expected = strings.TrimSuffix(expected, "ltx") + ext
		}
	}
	return d, key == expected && d.Epoch != 0 && d.TXID != 0 && d.Generation != (ID{}) && operation != (ID{})
}
