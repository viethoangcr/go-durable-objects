package client_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/viethoangcr/go-durable-objects/client"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func ExampleClient_Call() {
	c, err := client.New(client.Config{
		BaseURL: "http://inventory:8080",
		Headers: func(_ context.Context, h http.Header) error {
			h.Set("Authorization", "Bearer "+serviceToken())
			return nil
		},
	})
	if err != nil {
		panic(err)
	}
	op := client.Operation{
		Namespace: "inventory", ActorID: "acme:widget", Method: "reserve",
		Key: "order-1", Payload: []byte(`{"quantity":3}`),
	}
	res, err := c.Call(context.Background(), op)
	switch {
	case errors.Is(err, client.ErrUnknownOutcome):
		fmt.Println("unknown: store op and call it again later")
	case err != nil:
		fmt.Println("not applied:", err)
	case res.Provisional:
		fmt.Println("not durable yet")
	default:
		fmt.Println(string(res.Payload))
	}
}

func ExampleClient_Subscribe() {
	ctx := context.Background()
	c, err := client.New(client.Config{BaseURL: "http://inventory:8080"})
	if err != nil {
		panic(err)
	}
	stream, err := c.Subscribe(ctx, client.StreamOptions{
		Namespace: "inventory", ActorID: "acme:widget", Tag: "stock",
		AfterSeq: loadCursor(), Reconnect: true,
	})
	if err != nil {
		panic(err)
	}
	defer stream.Close()
	for {
		event, err := stream.Next(ctx)
		if err != nil {
			fmt.Println(err) // ErrGenerationChanged: reload the state, start from zero
			return
		}
		if err := saveEventAndCursor(event.Payload, event.Seq); err != nil {
			fmt.Println(err)
			return
		}
		if err := stream.Ack(event.Seq); err != nil {
			fmt.Println(err)
			return
		}
	}
}

// The generated gRPC client needs the same rules: one request value for every
// attempt, one overall deadline and an explicit unknown outcome.
func Example_grpcCall() {
	invoke := func(ctx context.Context, c actorv1.ActorServiceClient, req *actorv1.InvokeRequest) (*actorv1.InvokeResponse, error) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		unknown := false
		for retry := 1; ; retry++ {
			var trailer metadata.MD
			attempt, done := context.WithTimeout(ctx, 5*time.Second)
			res, err := c.Invoke(attempt, req, grpc.Trailer(&trailer))
			done()
			if err == nil {
				return res, nil // check res.Metadata["provisional"]
			}
			again := false
			switch status.Code(err) {
			case codes.ResourceExhausted: // without the trailer, the message is too large
				again = len(trailer.Get("overloaded")) > 0
				unknown = unknown || !again
			case codes.Aborted, codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
				again, unknown = true, true
			}
			wait := time.Duration(rand.Int64N(int64(min(2*time.Second, 100*time.Millisecond<<min(retry, 10)))))
			deadline, _ := ctx.Deadline()
			if !again || ctx.Err() != nil || time.Until(deadline) <= wait {
				if unknown {
					err = errors.Join(client.ErrUnknownOutcome, err)
				}
				return nil, err
			}
			select {
			case <-ctx.Done():
			case <-time.After(wait):
			}
		}
	}
	_ = invoke
}

// A gRPC stream follows the same cursor rules as Stream. Run follow in a loop
// with backoff, keep cursor between runs, and stop on InvalidArgument.
func Example_grpcStream() {
	follow := func(ctx context.Context, c actorv1.ActorServiceClient, cursor *uint64) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel() // releases the RPC, including after a gap
		stream, err := c.Stream(ctx)
		if err != nil {
			return err
		}
		err = stream.Send(&actorv1.StreamMessage{
			Namespace: "inventory", ActorId: "acme:widget", Type: "subscribe", Tag: "stock", AfterSeq: *cursor,
		})
		if err != nil {
			return err
		}
		for {
			f, err := stream.Recv()
			if err != nil {
				return err
			}
			switch {
			case f.Type == "subscribed" && f.HeadSeq < *cursor:
				return client.ErrGenerationChanged
			case f.Seq == 0 || f.Seq <= *cursor: // control, ephemeral or duplicate
				continue
			case f.Seq != *cursor+1:
				return client.ErrGap
			}
			if err := saveEventAndCursor(f.Payload, f.Seq); err != nil {
				return err
			}
			*cursor = f.Seq // only after the event is applied
		}
	}
	_ = follow
}

func serviceToken() string                    { return "token" }
func loadCursor() uint64                      { return 0 }
func saveEventAndCursor([]byte, uint64) error { return nil }
