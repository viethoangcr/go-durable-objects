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
)

// ID is a boot, generation or operation nonce, never a pod address.
type ID [16]byte

func NewID() (id ID) {
	rand.Read(id[:])
	return id
}

func (id ID) String() string { return hex.EncodeToString(id[:]) }

func NodeKey(node ID) string { return "meta/nodes/" + node.String() + ".json" }

// ActorKey keeps arbitrary actor IDs in a single, reversible path segment.
type ActorKey struct {
	path  string
	shard uint32
}

func NewActorKey(namespace, actorID string) (ActorKey, error) {
	if namespace == "" || actorID == "" {
		return ActorKey{}, errors.New("namespace and actor ID are required")
	}
	sum := sha256.Sum256([]byte("go-do-ns-v1\x00" + namespace))
	ns := base64.RawURLEncoding.EncodeToString(sum[:16])
	h := fnv.New32a()
	h.Write([]byte(ns + actorID))
	return ActorKey{
		path:  ns + "/" + base64.RawURLEncoding.EncodeToString([]byte(actorID)),
		shard: h.Sum32() & 15,
	}, nil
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
