package durable_test

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
)

// This example wires a durable manager by hand. The root godo package does the
// same for services that do not need this control.
func ExampleOpen() {
	registry := actor.Registry{ /* "inventory": inventory() */ }
	run := func(ctx context.Context) error {
		// Every deployment needs a prefix that no other deployment uses.
		const prefix = "inventory/v1/"
		startup, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		pub, err := durable.Open(startup, durable.Config{Store: durable.R2Config{
			Endpoint:        os.Getenv("R2_ENDPOINT"),
			Bucket:          "my-bucket",
			Prefix:          prefix,
			AccessKeyID:     os.Getenv("R2_ACCESS_KEY_ID"),
			SecretAccessKey: os.Getenv("R2_SECRET_ACCESS_KEY"),
		}})
		if err != nil {
			return err
		}
		// Closed last: draining the manager still publishes admitted turns.
		defer pub.Close()
		// Refuse migrations that conflict with those already used in the bucket.
		if err := pub.CheckSchemas(startup, durable.RegistrySchemas(registry)); err != nil {
			return err
		}

		m, err := actor.NewManager(registry, pub, actor.Options{BucketPrefix: prefix})
		if err != nil {
			return err
		}
		// Start listeners that call m.Invoke here, and stop them before draining.

		var lost error
		select {
		case <-ctx.Done():
		case <-pub.Done():
			// Another process may own these actors now. Stop serving and exit.
			lost = durable.ErrFenced
		}
		return errors.Join(lost, m.DrainErr(nil))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Print(err)
	}
}
