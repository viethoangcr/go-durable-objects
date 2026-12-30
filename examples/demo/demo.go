// Package demo registers the counter, chatroom and document actors served by
// examples/cmd/godo.
package demo

import (
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/examples/internal/actors/chatroom"
	"github.com/viethoangcr/go-durable-objects/examples/internal/actors/counter"
	"github.com/viethoangcr/go-durable-objects/examples/internal/actors/document"
)

// Registry returns the counter, chatroom and document actors.
func Registry() actor.Registry {
	return actor.Registry{
		chatroom.Namespace: chatroom.Definition(),
		counter.Namespace:  counter.Definition(),
		document.Namespace: document.Definition(),
	}
}

// EnableAlarms adds alarms to the counter actor.
func EnableAlarms(registry actor.Registry) {
	registry[counter.Namespace] = counter.EnableAlarms(registry[counter.Namespace])
}
