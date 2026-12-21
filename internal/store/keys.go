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
)

// ID is a boot, generation or operation nonce, never a pod address.
type ID [16]byte

func NewID() (id ID) {
	rand.Read(id[:])
	return id
}

func (id ID) String() string { return hex.EncodeToString(id[:]) }

func (id ID) MarshalText() ([]byte, error) { return []byte(id.String()), nil }

func (id *ID) UnmarshalText(text []byte) error {
	if len(text) != hex.EncodedLen(len(id)) {
		return errors.New("invalid ID length")
	}
	_, err := hex.Decode(id[:], text)
	return err
}

func NodeKey(node ID) string { return "meta/nodes/" + node.String() + ".json" }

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

func NamespaceHash(namespace string) string {
	sum := sha256.Sum256([]byte("go-do-ns-v1\x00" + namespace))
	return base64.RawURLEncoding.EncodeToString(sum[:16])
}

func ParseLeader(key string) (ActorKey, bool) {
	p := strings.Split(key, "/")
	if len(p) != 5 || p[0] != "meta" || p[1] != "do" || p[4] != "leader.json" {
		return ActorKey{}, false
	}
	return parseActor(p[2], p[3])
}

// Hint returns the alarm hint key using the full 16-shard layout.
func (k ActorKey) Hint(atMillis uint64, generation, nonce ID) string {
	return k.HintSharded(atMillis, generation, nonce, 16)
}

// HintSharded returns the alarm hint key mapped into shards in [1, 16].
func (k ActorKey) HintSharded(atMillis uint64, generation, nonce ID, shards int) string {
	return k.AlarmSharded(atMillis, shards) + "/" + generation.String() + "-" + nonce.String()
}

type AlarmHint struct {
	Actor             ActorKey
	NamespaceHash, ID string
	Generation        ID
	Millis            uint64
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

func ParseHint(key string) (AlarmHint, bool) {
	p := strings.Split(key, "/")
	if len(p) != 7 || p[0] != "meta" || p[1] != "alarms" || len(p[2]) != 2 || len(p[3]) < 3 {
		return AlarmHint{}, false
	}
	shard, err := strconv.ParseUint(p[2], 16, 8)
	if err != nil || shard >= 16 || fmt.Sprintf("%02x", shard) != p[2] {
		return AlarmHint{}, false
	}
	k, ok := parseActor(p[4], p[5])
	g, n, _ := strings.Cut(p[6], "-")
	var generation, nonce ID
	ms, err := strconv.ParseUint(p[3][2:], 16, 63)
	if !ok || err != nil || generation.UnmarshalText([]byte(g)) != nil || nonce.UnmarshalText([]byte(n)) != nil ||
		key != fmt.Sprintf("meta/alarms/%02x/%s/%s/%s-%s", shard, asc(ms), k.path, generation.String(), nonce.String()) {
		return AlarmHint{}, false
	}
	id, _ := base64.RawURLEncoding.DecodeString(p[5])
	return AlarmHint{k, p[4], string(id), generation, ms}, true
}

func actorShard(ns, actorID string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(ns + actorID))
	return h.Sum32() & 15
}

func (k ActorKey) Leader() string { return "meta/do/" + k.path + "/leader.json" }

func (k ActorKey) Alarm(atMillis uint64) string {
	return k.AlarmSharded(atMillis, 16)
}

// AlarmShardPrefix returns the LIST prefix for one alarm shard in [0, 15].
func AlarmShardPrefix(shard int) string {
	return fmt.Sprintf("meta/alarms/%02x/", shard)
}

func (k ActorKey) AlarmSharded(atMillis uint64, shards int) string {
	s := k.shard
	if shards > 0 && shards < 16 {
		s = k.shard % uint32(shards)
	}
	return fmt.Sprintf("meta/alarms/%02x/%s/%s", s, asc(atMillis), k.path)
}

// BlobRoot is the object-storage prefix for immutable actor blob sidecars.
const BlobRoot = "blobs/"

// BlobKey identifies a canonical immutable sidecar blob under
// blobs/<nsHash>/<b64ID>/<generation>/<epoch>-<sha256>.
type BlobKey struct {
	Actor      ActorKey
	Generation ID
	Epoch      uint64
	SHA256     [32]byte
}

// ActorBlobPrefix returns the LIST prefix covering all blob sidecars across
// generations for this actor.
func (k ActorKey) ActorBlobPrefix() string {
	return BlobRoot + k.path + "/"
}

// BlobPrefix returns the LIST prefix covering all blob sidecars for one actor
// generation.
func (k ActorKey) BlobPrefix(generation ID) string {
	return k.ActorBlobPrefix() + generation.String() + "/"
}

// Blob returns the canonical immutable object key for a content-addressed
// sidecar blob identified by its lowercase 64-character SHA-256 hex digest.
func (k ActorKey) Blob(generation ID, epoch uint64, sha256Hex string) string {
	return k.BlobPrefix(generation) + strconv.FormatUint(epoch, 10) + "-" + sha256Hex
}

// ParseBlobKey validates a canonical sidecar blob key and rejects non-canonical
// encodings, uppercase hex digests, zero generations, or path traversal.
func ParseBlobKey(key string) (BlobKey, bool) {
	p := strings.Split(key, "/")
	if len(p) != 5 || p[0] != "blobs" {
		return BlobKey{}, false
	}
	actor, ok := parseActor(p[1], p[2])
	if !ok {
		return BlobKey{}, false
	}
	var gen ID
	if gen.UnmarshalText([]byte(p[3])) != nil || gen == (ID{}) {
		return BlobKey{}, false
	}
	epochText, hashText, ok := strings.Cut(p[4], "-")
	if !ok || !ValidBlobDigest(hashText) {
		return BlobKey{}, false
	}
	epoch, err := strconv.ParseUint(epochText, 10, 64)
	if err != nil || epoch == 0 {
		return BlobKey{}, false
	}
	var sum [32]byte
	_, _ = hex.Decode(sum[:], []byte(hashText))
	expected := actor.Blob(gen, epoch, hashText)
	if key != expected {
		return BlobKey{}, false
	}
	return BlobKey{Actor: actor, Generation: gen, Epoch: epoch, SHA256: sum}, true
}

// ValidBlobDigest reports whether text is a canonical SHA-256 digest.
func ValidBlobDigest(text string) bool {
	if len(text) != 64 {
		return false
	}
	for i := range len(text) {
		b := text[i]
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}

// DataPrefix isolates deletion and late uploads from a recreated actor (§15.2).
func (k ActorKey) DataPrefix(generation ID) string {
	return "data/do/" + k.path + "/" + generation.String() + "/"
}

func (k ActorKey) Log(generation ID, epoch, seq uint64, operation ID) string {
	return k.DataPrefix(generation) + "log/" + desc(epoch) + "/" + asc(seq) + "-" + operation.String() + ".ltx"
}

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
		if ext == "json" || ext == "ack" {
			expected = strings.TrimSuffix(expected, "ltx") + ext
		}
	}
	return d, key == expected && d.Epoch != 0 && d.TXID != 0 && d.Generation != (ID{}) && operation != (ID{})
}
