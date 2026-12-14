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
	sum := sha256.Sum256([]byte("go-do-ns-v1\x00" + namespace))
	ns := base64.RawURLEncoding.EncodeToString(sum[:16])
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

func actorShard(ns, actorID string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(ns + actorID))
	return h.Sum32() & 15
}

func (k ActorKey) Leader() string { return "meta/do/" + k.path + "/leader.json" }

func (k ActorKey) Alarm(atMillis uint64) string {
	return fmt.Sprintf("meta/alarms/%02x/%s/%s", k.shard, asc(atMillis), k.path)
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
	Extension   string
}

func ParseDataKey(key string) (DataKey, bool) {
	p := strings.Split(key, "/")
	if len(p) != 8 || p[0] != "data" || p[1] != "do" || p[5] != "log" && p[5] != "snapshot" {
		return DataKey{}, false
	}
	ns, err := base64.RawURLEncoding.DecodeString(p[2])
	if err != nil || len(ns) != 16 || base64.RawURLEncoding.EncodeToString(ns) != p[2] {
		return DataKey{}, false
	}
	id, err := base64.RawURLEncoding.DecodeString(p[3])
	if err != nil || len(id) == 0 || base64.RawURLEncoding.EncodeToString(id) != p[3] {
		return DataKey{}, false
	}
	actor := ActorKey{path: p[2] + "/" + p[3], shard: actorShard(p[2], string(id))}
	d := DataKey{Actor: actor, Snapshot: p[5] == "snapshot"}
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
	expected := d.Actor.Log(d.Generation, d.Epoch, tx, operation)
	if d.Snapshot {
		d.TXID = ^tx
		expected = d.Actor.Snapshot(d.Generation, d.Epoch, d.TXID, operation)
	}
	if ext == "idx" && d.Snapshot || ext == "json" && !d.Snapshot || ext == "ack" {
		expected = strings.TrimSuffix(expected, "ltx") + ext
	}
	return d, key == expected && d.Epoch != 0 && d.TXID != 0 && d.Generation != (ID{}) && operation != (ID{})
}
