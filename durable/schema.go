package durable

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"
	"strings"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// NamespaceSchema advertises one namespace's supported migration version and
// deterministic cumulative migration-chain digests.
type NamespaceSchema struct {
	MaxSchema uint32 `json:"max_schema_version"`
	// History hashes each migration's exact text, for peers without Digests.
	History []string `json:"history,omitempty"`
	// Digests ignores most formatting; see canonicalMigration.
	Digests []string `json:"digests,omitempty"`
}

// Equal reports whether s and other declare identical version and history digests.
func (s NamespaceSchema) Equal(other NamespaceSchema) bool {
	return s.MaxSchema == other.MaxSchema && slices.Equal(s.History, other.History) &&
		slices.Equal(s.Digests, other.Digests)
}

// Clone returns a copy of s with independent slices.
func (s NamespaceSchema) Clone() NamespaceSchema {
	s.History = slices.Clone(s.History)
	s.Digests = slices.Clone(s.Digests)
	return s
}

// valid also accepts Digests without History, which a later release writes.
func (s NamespaceSchema) valid() bool {
	n := int(s.MaxSchema)
	complete := len(s.History) == n || len(s.Digests) == n
	return complete && (len(s.History) == 0 || len(s.History) == n) && (len(s.Digests) == 0 || len(s.Digests) == n)
}

// CompatibleWith reports whether s can serve requiredSchema without diverging
// from expected's migration history.
func (s NamespaceSchema) CompatibleWith(requiredSchema uint32, expected NamespaceSchema) bool {
	if !s.valid() || !expected.valid() || s.MaxSchema < requiredSchema {
		return false
	}
	a, b := s.Digests, expected.Digests
	if len(a) == 0 || len(b) == 0 {
		a, b = s.History, expected.History
	}
	n := int(min(s.MaxSchema, expected.MaxSchema))
	return len(a) >= n && len(b) >= n && slices.Equal(a[:n], b[:n])
}

// RegistrySchemas derives per-namespace migration versions and cumulative
// chain digests from reg.
func RegistrySchemas(reg actor.Registry) map[string]NamespaceSchema {
	if len(reg) == 0 {
		return nil
	}
	out := make(map[string]NamespaceSchema, len(reg))
	for ns, def := range reg {
		out[ns] = NamespaceSchema{
			MaxSchema: uint32(len(def.Migrations)),
			History:   chainDigests("godo-schema-v1\x00"+ns, def.Migrations, func(sql string) string { return sql }),
			Digests:   chainDigests("godo-schema-v2\x00"+ns, def.Migrations, canonicalMigration),
		}
	}
	return out
}

func chainDigests(seed string, migrations []string, text func(string) string) []string {
	var out []string
	prev := sha256.Sum256([]byte(seed))
	for _, script := range migrations {
		prev = sha256.Sum256(append(append(prev[:], 0), text(script)...))
		out = append(out, hex.EncodeToString(prev[:8]))
	}
	return out
}

// canonicalMigration drops comments and redundant whitespace, so formatting does
// not change a digest. It returns sql unchanged when it contains SELECT, since
// SQLite can name columns after an expression's text, or VIRTUAL, since modules
// see their raw arguments, or when it is malformed or has parameters. A comment
// that names a type also counts: inside a column's type, SQLite reads it too.
//
// Its output is part of the stored history: never change it.
func canonicalMigration(sql string) string {
	up := strings.ToUpper(sql)
	if strings.Contains(up, "SELECT") || strings.Contains(up, "VIRTUAL") || strings.ContainsAny(sql, "$@:#\x00\v") {
		return sql
	}
	s := strings.TrimPrefix(sql, "\ufeff")
	var out []byte
	gap := false
	for i := 0; i < len(s); {
		start, c := i, s[i]
		switch {
		case strings.IndexByte(" \t\n\f\r", c) >= 0:
			i++
			gap = true
			continue
		case strings.HasPrefix(s[i:], "--"):
			if n := strings.IndexByte(s[i:], '\n'); n >= 0 {
				i += n
			} else {
				i = len(s)
			}
			if namesType(s[start:i]) {
				return sql
			}
			gap = true
			continue
		case strings.HasPrefix(s[i:], "/*"):
			n := strings.Index(s[i+2:], "*/")
			if n < 0 {
				return sql
			}
			i += n + 4
			if namesType(s[start:i]) {
				return sql
			}
			gap = true
			continue
		case strings.IndexByte("'\"`[", c) >= 0:
			end := c
			if c == '[' {
				end = ']'
			}
			n := strings.IndexByte(s[i+1:], end)
			if n < 0 {
				return sql
			}
			i += n + 2
		default:
			i++
		}
		if gap && len(out) > 0 && strings.IndexByte("(),;", out[len(out)-1]) < 0 && strings.IndexByte("(),;", c) < 0 {
			out = append(out, ' ')
		}
		gap = false
		out = append(out, s[start:i]...)
	}
	return strings.TrimRight(string(out), ";")
}

// namesType reports whether text can decide a column's affinity. See
// https://sqlite.org/datatype3.html#determination_of_column_affinity.
func namesType(text string) bool {
	text = strings.ToUpper(text)
	return slices.ContainsFunc([]string{"INT", "CHAR", "CLOB", "TEXT", "BLOB", "REAL", "FLOA", "DOUB"}, func(name string) bool {
		return strings.Contains(text, name)
	})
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
