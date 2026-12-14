// Command balance exercises public DNS and round_robin from inside the cluster.
package main

import (
	"context"
	"fmt"
	"log"
	"maps"
	"net"
	"os"
	"slices"
	"time"

	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	_ "google.golang.org/grpc/balancer/roundrobin"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	const host = "godo-grpc.default.svc.cluster.local"
	ips, err := net.DefaultResolver.LookupHost(ctx, host)
	check(err)
	want := os.Args[1:]
	slices.Sort(want)
	slices.Sort(ips)
	if len(want) != 3 || !slices.Equal(ips, want) {
		log.Fatalf("DNS: got %v want %v", ips, want)
	}
	conn, err := grpc.NewClient("dns:///"+host+":9090",
		grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))
	check(err)
	defer conn.Close()
	client := pb.NewActorServiceClient(conn)
	get := func() string {
		var p peer.Peer
		res, err := client.Invoke(ctx, &pb.InvokeRequest{Namespace: "counter", ActorId: "race", Method: "get"}, grpc.Peer(&p))
		check(err)
		if string(res.Payload) != "49" {
			log.Fatalf("unexpected shared counter: %q", res.Payload)
		}
		return p.Addr.String()
	}
	// The first subchannel can become ready before its siblings.
	ready := map[string]bool{}
	for len(ready) < len(want) {
		ready[get()] = true
	}
	var subscriptions []pb.ActorService_StreamClient
	for i := range 4 {
		room := fmt.Sprintf("shard-%d", i)
		streams := map[string]pb.ActorService_StreamClient{}
		for range want {
			s, err := client.Stream(ctx)
			check(err)
			check(s.Send(&pb.StreamMessage{Type: "subscribe", Namespace: "chatroom", ActorId: room}))
			f, err := s.Recv()
			check(err)
			p, ok := peer.FromContext(s.Context())
			if !ok || f.Type != "subscribed" {
				log.Fatalf("missing peer or subscription: %v", f)
			}
			streams[p.Addr.String()] = s
		}
		if len(streams) != len(want) {
			log.Fatalf("stream peers: %v", slices.Collect(maps.Keys(streams)))
		}
		check(streams[want[i%3]+":9090"].Send(&pb.StreamMessage{Type: "ephemeral.broadcast", Payload: []byte(room)}))
		for _, s := range streams {
			f, err := s.Recv()
			check(err)
			if f.Type != "ephemeral.broadcast" || string(f.Payload) != room {
				log.Fatalf("wrong broadcast: %v", f)
			}
			subscriptions = append(subscriptions, s)
		}
	}
	counts := map[string]int{}
	for range 12 {
		counts[get()]++
	}
	for _, ip := range want {
		if counts[ip+":9090"] != 4 {
			log.Fatalf("unbalanced unary calls: %v", counts)
		}
	}
	for _, s := range subscriptions {
		check(s.Send(&pb.StreamMessage{Type: "ping"}))
		f, err := s.Recv()
		check(err)
		if f.Type != "pong" {
			log.Fatalf("subscription did not survive unary calls: %v", f)
		}
	}
	fmt.Println(host, "four room broadcasts on each pod; unary distribution", counts, "live subscriptions", len(subscriptions))
}
