// Command probe drives the real internal RPC through a kind port-forward.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/cluster"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func main() {
	creds, err := cluster.Credentials(filepath.Dir(os.Args[0]))
	if err != nil {
		log.Fatal(err)
	}
	c, err := grpc.NewClient(os.Args[1], grpc.WithTransportCredentials(creds))
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if os.Args[2] != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "x-expected-node-id", os.Args[2])
	}
	if os.Args[3] != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "x-expected-epoch", os.Args[3])
	}
	res, err := pb.NewInternalActorServiceClient(c).ForwardInvoke(ctx, &pb.InvokeRequest{Namespace: "counter", ActorId: os.Args[4], Method: "increment", IdempotencyKey: os.Args[5]})
	if err != nil {
		fmt.Println(status.Code(err), status.Convert(err).Message())
		return
	}
	fmt.Println(string(res.Payload))
}
