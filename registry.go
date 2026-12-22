package godo

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Register adds a single actor namespace before Start. It rejects empty
// namespaces, definitions without runnable methods, duplicate namespaces, and
// calls after Start.
func (a *App) Register(namespace string, def actor.Definition) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shuttingDown.Load() {
		return ErrClosed
	}
	if a.startDone != nil || a.started {
		return ErrAlreadyStarted
	}
	if err := validateDefinition(namespace, def, a.registry); err != nil {
		return err
	}
	a.registry[namespace] = cloneDefinition(def)
	return nil
}

// RegisterAll atomically validates and registers every namespace in reg before
// Start. If any entry is invalid or duplicated, no namespaces are added.
func (a *App) RegisterAll(reg actor.Registry) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shuttingDown.Load() {
		return ErrClosed
	}
	if a.startDone != nil || a.started {
		return ErrAlreadyStarted
	}
	staged := maps.Clone(a.registry)
	for ns, def := range reg {
		if err := validateDefinition(ns, def, staged); err != nil {
			return err
		}
		staged[ns] = cloneDefinition(def)
	}
	a.registry = staged
	return nil
}

func validateDefinition(namespace string, def actor.Definition, existing actor.Registry) error {
	if namespace == "" {
		return errors.New("actor namespace cannot be empty")
	}
	if _, dup := existing[namespace]; dup {
		return fmt.Errorf("%w: %q", ErrDuplicateNamespace, namespace)
	}
	if def.WriteBehindWindow != 0 {
		return fmt.Errorf("namespace %q: configure write-behind through Config.WriteBehindWindows", namespace)
	}
	if len(def.Methods) == 0 {
		return fmt.Errorf("namespace %q must register at least one method", namespace)
	}
	for name, method := range def.Methods {
		if name == "" || method.Handle == nil {
			return fmt.Errorf("namespace %q method %q must have a non-empty name and Handle", namespace, name)
		}
	}
	return nil
}

func cloneDefinition(def actor.Definition) actor.Definition {
	def.Methods = maps.Clone(def.Methods)
	def.Migrations = slices.Clone(def.Migrations)
	if def.Streams != nil {
		streams := *def.Streams
		def.Streams = &streams
	}
	return def
}
