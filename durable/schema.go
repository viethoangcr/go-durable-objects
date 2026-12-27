package durable

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// NamespaceSchema advertises one namespace's supported migration version,
// durability mode, routing mode, and deterministic cumulative migration-chain
// digests.
type NamespaceSchema struct {
	MaxSchema  uint32   `json:"max_schema_version"`
	History    []string `json:"history,omitempty"`
	Ephemeral  bool     `json:"ephemeral,omitempty"`
	Rendezvous bool     `json:"rendezvous,omitempty"`
}

// Equal reports whether s and other declare identical version, mode, routing,
// and history digests.
func (s NamespaceSchema) Equal(other NamespaceSchema) bool {
	return s.MaxSchema == other.MaxSchema && s.Ephemeral == other.Ephemeral &&
		s.Rendezvous == other.Rendezvous && slices.Equal(s.History, other.History)
}

// Clone returns a copy of s with an independent History slice.
func (s NamespaceSchema) Clone() NamespaceSchema {
	s.History = slices.Clone(s.History)
	return s
}

func (s NamespaceSchema) valid() bool {
	return len(s.History) == int(s.MaxSchema)
}

// CompatibleWith reports whether s can serve requiredSchema without diverging
// from expected's migration history, durability mode, or routing mode.
func (s NamespaceSchema) CompatibleWith(requiredSchema uint32, expected NamespaceSchema) bool {
	if !s.valid() || !expected.valid() || s.Ephemeral != expected.Ephemeral ||
		s.Rendezvous != expected.Rendezvous || s.MaxSchema < requiredSchema {
		return false
	}
	n := min(len(s.History), len(expected.History))
	return slices.Equal(s.History[:n], expected.History[:n])
}

// RegistrySchemas derives per-namespace migration versions and cumulative
// chain digests from reg.
func RegistrySchemas(reg actor.Registry) map[string]NamespaceSchema {
	if len(reg) == 0 {
		return nil
	}
	out := make(map[string]NamespaceSchema, len(reg))
	for ns, def := range reg {
		var history []string
		if len(def.Migrations) > 0 {
			history = make([]string, len(def.Migrations))
			prev := sha256.Sum256([]byte("godo-schema-v1\x00" + ns))
			for i, script := range def.Migrations {
				h := sha256.New()
				h.Write(prev[:])
				h.Write([]byte{0})
				h.Write([]byte(script))
				var sum [sha256.Size]byte
				h.Sum(sum[:0])
				prev = sum
				history[i] = hex.EncodeToString(sum[:8])
			}
		}
		out[ns] = NamespaceSchema{
			MaxSchema:  uint32(len(def.Migrations)),
			History:    history,
			Ephemeral:  def.Ephemeral,
			Rendezvous: def.RendezvousRouting,
		}
	}
	return out
}

func cloneNamespaces(in map[string]NamespaceSchema) map[string]NamespaceSchema {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]NamespaceSchema, len(in))
	for k, v := range in {
		out[k] = v.Clone()
	}
	return out
}

// Equal reports whether p and other have identical peer metadata and namespace
// schema advertisements.
func (p Peer) Equal(other Peer) bool {
	return p.Node == other.Node &&
		p.Address == other.Address &&
		p.MaxSchema == other.MaxSchema &&
		p.Binary == other.Binary &&
		p.Draining == other.Draining &&
		p.Cordoned == other.Cordoned &&
		maps.EqualFunc(p.Namespaces, other.Namespaces, NamespaceSchema.Equal)
}

// IsZero reports whether p has no identity, address, version, flags, or
// namespace schema metadata set.
func (p Peer) IsZero() bool {
	return p.Equal(Peer{})
}

// Clone returns a deep copy of p with independent namespace schema maps and slices.
func (p Peer) Clone() Peer {
	p.Namespaces = cloneNamespaces(p.Namespaces)
	return p
}

// SupportsNamespace reports whether p can safely serve namespace at schema
// without diverging from expected's migration history. Peers that advertise
// Namespaces reject absent namespaces; legacy peers without Namespaces fall
// back to MaxSchema.
func (p Peer) SupportsNamespace(namespace string, schema uint32, expected NamespaceSchema) bool {
	if len(p.Namespaces) > 0 {
		ns, ok := p.Namespaces[namespace]
		if !ok {
			return false
		}
		return ns.CompatibleWith(schema, expected)
	}
	return p.MaxSchema >= schema
}

// SchemaFor returns p's advertised maximum schema version for namespace.
// Legacy peers without Namespaces return (MaxSchema, true).
func (p Peer) SchemaFor(namespace string) (uint32, bool) {
	if len(p.Namespaces) > 0 {
		ns, ok := p.Namespaces[namespace]
		return ns.MaxSchema, ok
	}
	return p.MaxSchema, true
}
