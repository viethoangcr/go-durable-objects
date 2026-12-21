package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// SettingDoc describes one operator environment variable, its default, valid
// range, operational meaning, and tuning guidance.
type SettingDoc struct {
	Name        string
	Subsystem   string
	Default     string
	Range       string
	DurableOnly bool
	Meaning     string
	Tuning      string
}

func (d SettingDoc) doc(subsystem string) SettingDoc {
	if d.Subsystem == "" {
		d.Subsystem = subsystem
	}
	return d
}

type settingSpec interface {
	doc(subsystem string) SettingDoc
}

type intSpec struct {
	name        string
	def         int
	min         int
	max         int
	durableOnly bool
	defText     string
	rangeText   string
	meaning     string
	tuning      string
}

func (s intSpec) parse(getenv func(string) string) (int, error) {
	return parseIntRange(getenv, s.name, s.def, s.min, s.max)
}

func (s intSpec) doc(subsystem string) SettingDoc {
	def := s.defText
	if def == "" {
		def = strconv.Itoa(s.def)
	}
	rng := s.rangeText
	if rng == "" {
		if s.max > 0 {
			rng = fmt.Sprintf("%d..%d", s.min, s.max)
		} else {
			rng = fmt.Sprintf(">= %d", s.min)
		}
	}
	return SettingDoc{
		Name:        s.name,
		Subsystem:   subsystem,
		Default:     def,
		Range:       rng,
		DurableOnly: s.durableOnly,
		Meaning:     s.meaning,
		Tuning:      s.tuning,
	}
}

type boolSpec struct {
	name        string
	def         bool
	durableOnly bool
	defText     string
	meaning     string
	tuning      string
}

func (s boolSpec) parse(getenv func(string) string) (bool, error) {
	return s.parseDefault(getenv, s.def)
}

func (s boolSpec) parseDefault(getenv func(string) string, def bool) (bool, error) {
	return parseBool(s.name, getenv(s.name), def)
}

func (s boolSpec) doc(subsystem string) SettingDoc {
	def := s.defText
	if def == "" {
		if s.def {
			def = "1"
		} else {
			def = "0"
		}
	}
	return SettingDoc{
		Name:        s.name,
		Subsystem:   subsystem,
		Default:     def,
		Range:       "0 | 1",
		DurableOnly: s.durableOnly,
		Meaning:     s.meaning,
		Tuning:      s.tuning,
	}
}

func docsFor(subsystem string, specs ...settingSpec) []SettingDoc {
	out := make([]SettingDoc, 0, len(specs))
	for _, s := range specs {
		out = append(out, s.doc(subsystem))
	}
	return out
}

// Catalog returns the canonical list of godo operator environment variables
// assembled from each subsystem's declarative specs. It backs
// `godo -help-config` and derives DurableOnlyEnvVars.
func Catalog() []SettingDoc {
	var out []SettingDoc
	out = append(out, storeSettingDocs()...)
	out = append(out, coreSettingDocs()...)
	out = append(out, actorSettingDocs()...)
	out = append(out, evictionSettingDocs()...)
	out = append(out, storageSettingDocs()...)
	out = append(out, alarmSettingDocs()...)
	out = append(out, diagnosticsSettingDocs()...)
	return out
}

// DurableOnlyEnvVars lists environment variables that must be rejected in
// volatile -local mode. It is derived directly from Catalog().
var DurableOnlyEnvVars = durableOnlyEnvVars()

func durableOnlyEnvVars() []string {
	var out []string
	for _, s := range Catalog() {
		if s.DurableOnly {
			out = append(out, s.Name)
		}
	}
	return out
}

// RejectDurableEnvInLocal rejects any durable-only environment variable when
// running in -local volatile mode.
func RejectDurableEnvInLocal() error {
	return rejectDurableEnv(os.Getenv)
}

func rejectDurableEnv(getenv func(string) string) error {
	for _, name := range DurableOnlyEnvVars {
		if getenv(name) != "" {
			return fmt.Errorf("%s cannot be used with -local", name)
		}
	}
	return nil
}

// FormatCatalog formats Catalog() grouped by subsystem for CLI help output.
func FormatCatalog() string {
	var b strings.Builder
	b.WriteString("godo configuration environment variables\n")
	b.WriteString("Booleans require strict 0 or 1; out-of-range values fail fast at startup.\n")
	b.WriteString("Settings marked [durable-only] are rejected when running with -local.\n")
	lastSub := ""
	for _, s := range Catalog() {
		if s.Subsystem != lastSub {
			lastSub = s.Subsystem
			fmt.Fprintf(&b, "\n=== %s ===\n", lastSub)
		}
		tag := ""
		if s.DurableOnly {
			tag = " [durable-only]"
		}
		fmt.Fprintf(&b, "\n%s%s\n  default: %s | range: %s\n  meaning: %s\n  tuning:  %s\n",
			s.Name, tag, s.Default, s.Range, s.Meaning, s.Tuning)
	}
	return b.String()
}
