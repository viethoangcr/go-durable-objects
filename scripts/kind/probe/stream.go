package main

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/gorilla/websocket"
	pb "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

// The Python ledger controls every send and receive. In particular, withholding
// a receive applies real HTTP/2 backpressure, without a client buffering loop.
func pump(protocol, addr string) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Hour)
	defer cancel()
	var send func(*pb.StreamMessage) error
	var recv func() (*pb.StreamMessage, error)
	if protocol == "grpc" {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithStaticStreamWindowSize(65535))
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		stream, err := pb.NewActorServiceClient(conn).Stream(ctx)
		if err != nil {
			log.Fatal(err)
		}
		send, recv = stream.Send, stream.Recv
	} else {
		conn, _, err := websocket.DefaultDialer.DialContext(ctx, "ws://"+addr+"/v1/actors/chatroom/room/ws", nil)
		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()
		send = func(f *pb.StreamMessage) error {
			b, err := protojson.Marshal(f)
			if err != nil {
				return err
			}
			return conn.WriteMessage(websocket.TextMessage, b)
		}
		recv = func() (*pb.StreamMessage, error) {
			_, b, err := conn.ReadMessage()
			if err != nil {
				return nil, err
			}
			f := new(pb.StreamMessage)
			return f, protojson.Unmarshal(b, f)
		}
	}
	out := jsontext.NewEncoder(os.Stdout)
	scan := bufio.NewScanner(os.Stdin)
	for scan.Scan() {
		if scan.Text() == "recv" {
			f, err := recv()
			if err != nil {
				var closeErr *websocket.CloseError
				code := status.Code(err).String()
				if errors.As(err, &closeErr) {
					code = fmt.Sprint(closeErr.Code)
				}
				log.Printf("probe recv %s %s closed=%s error=%q context=%v", protocol, addr, code, err, ctx.Err())
				json.MarshalEncode(out, map[string]string{"closed": code})
				return
			}
			if err := json.MarshalEncode(out, f, json.OmitZeroStructFields(true)); err != nil {
				log.Fatal(err)
			}
			continue
		}
		f := new(pb.StreamMessage)
		if err := protojson.Unmarshal(scan.Bytes(), f); err != nil {
			log.Fatal(err)
		}
		if err := send(f); err != nil {
			log.Fatal(err)
		}
	}
	if err := scan.Err(); err != nil {
		log.Fatal(err)
	}
}
