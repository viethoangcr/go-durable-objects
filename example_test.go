package godo_test

import (
	"context"
	"fmt"
	"log"

	godo "github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/actor"
)

func Example() {
	ctx := context.Background()
	app, err := godo.New(godo.Config{Volatile: true})
	if err != nil {
		log.Fatal(err)
	}
	err = app.Register("greeter", actor.Definition{
		Methods: map[string]actor.Method{
			"hello": {ReadOnly: true, Handle: func(_ context.Context, _ *actor.Turn, req *actor.Request) (*actor.Response, error) {
				return &actor.Response{Payload: []byte("hello " + req.GetActorId())}, nil
			}},
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := app.Start(ctx); err != nil {
		log.Fatal(err)
	}
	res, err := app.Invoke(ctx, &actor.Request{Namespace: "greeter", ActorId: "gopher", Method: "hello"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(res.GetPayload()))
	if err := app.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
	// Output: hello gopher
}
