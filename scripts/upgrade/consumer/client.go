package main

import (
	"context"
	"fmt"

	"github.com/viethoangcr/go-durable-objects/client"
)

// v0.1.0-rc.1 has no client package, so only the candidate build gets this file.
func init() { commands["client"] = callClient }

// callClient takes ADDRESS KEY AMOUNT, adds, then replays the first event.
func callClient(ctx context.Context, args []string) error {
	c, err := client.New(client.Config{BaseURL: "http://" + args[0]})
	if err != nil {
		return err
	}
	res, err := c.Call(ctx, client.Operation{Namespace: "ledger", ActorID: actorID, Method: "add", Key: args[1], Payload: []byte(args[2])})
	if err != nil {
		return err
	}
	stream, err := c.Subscribe(ctx, client.StreamOptions{Namespace: "ledger", ActorID: actorID})
	if err != nil {
		return err
	}
	defer stream.Close()
	event, err := stream.Next(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("%s, event %d %s\n", res.Payload, event.Seq, event.Payload)
	return nil
}
