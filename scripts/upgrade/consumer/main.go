// Command consumer is a downstream service and its upstream in one binary.
// scripts/test-upgrade.sh builds this file against the previous release and the
// candidate, so it may use only API that both have.
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	godo "github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/actor"
	actorv1 "github.com/viethoangcr/go-durable-objects/proto/actor/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const actorID = "acme:main"

// Each command gets the arguments after its name.
var commands = map[string]func(context.Context, []string) error{
	"serve":    serve,
	"embedded": embedded,
	"http":     callHTTP,
	"grpc":     callGRPC,
	"follow":   follow,
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) < 2 || commands[os.Args[1]] == nil {
		log.Fatal("unknown command")
	}
	if err := commands[os.Args[1]](ctx, os.Args[2:]); err != nil {
		log.Fatal(err)
	}
}

// newApp returns the first release of the application. The next release appends
// a ledger migration and adds a namespace that acknowledges before it is durable.
func newApp(next bool, change func(*godo.Config)) (*godo.App, error) {
	cfg, err := godo.ConfigFromEnv()
	if err != nil {
		return nil, err
	}
	migrations := []string{`CREATE TABLE ledger(total INTEGER NOT NULL); INSERT INTO ledger VALUES(0)`}
	if next {
		migrations = append(migrations, `ALTER TABLE ledger ADD COLUMN note TEXT NOT NULL DEFAULT ''`)
		cfg.WriteBehindWindows = map[string]time.Duration{"audit": 5 * time.Second}
	}
	change(&cfg)
	app, err := godo.New(cfg)
	if err != nil {
		return nil, err
	}
	if err := app.Register("ledger", definition(migrations, true)); err != nil {
		return nil, err
	}
	if next {
		if err := app.Register("audit", definition(migrations[:1], false)); err != nil {
			return nil, err
		}
	}
	return app, nil
}

func definition(migrations []string, events bool) actor.Definition {
	def := actor.Definition{Migrations: migrations, Methods: map[string]actor.Method{
		"get": {ReadOnly: true, Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			return total(turn.SQL.QueryRowContext(ctx, "SELECT total FROM ledger"))
		}},
		"add": {Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
			amount, err := strconv.Atoi(string(req.GetPayload()))
			if err != nil {
				return nil, actor.ErrInvalid
			}
			res, err := total(turn.SQL.QueryRowContext(ctx, "UPDATE ledger SET total=total+? RETURNING total", amount))
			if err != nil || !events {
				return res, err
			}
			_, err = turn.EmitBroadcast(ctx, "", "added", req.GetPayload())
			return res, err
		}},
	}}
	if events {
		def.Streams = &actor.StreamConfig{}
	}
	return def
}

func total(row *sql.Row) (*actor.Response, error) {
	var n int
	if err := row.Scan(&n); err != nil {
		return nil, err
	}
	return &actor.Response{Payload: []byte(strconv.Itoa(n))}, nil
}

// serve is the managed server: godo owns the listeners and shutdown.
func serve(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("serve", flag.ExitOnError)
	next := flags.Bool("next", false, "run the application's next release")
	httpAddr := flags.String("http", "127.0.0.1:0", "HTTP listen address")
	grpcAddr := flags.String("grpc", "127.0.0.1:0", "gRPC listen address")
	if err := flags.Parse(args); err != nil {
		return err
	}
	app, err := newApp(*next, func(cfg *godo.Config) {
		cfg.Server.HTTPAddr, cfg.Server.GRPCAddr, cfg.Server.HealthAddr = *httpAddr, *grpcAddr, ""
	})
	if err != nil {
		return err
	}
	if err := app.Start(ctx); err != nil {
		return err
	}
	log.Printf("listening on %s %s", app.HTTPAddr(), app.GRPCAddr())
	return app.Run(ctx)
}

// embedded adds in process, then reads through a listener the caller owns.
func embedded(ctx context.Context, args []string) (err error) {
	app, err := newApp(false, func(cfg *godo.Config) {
		cfg.Server.HTTPAddr, cfg.Server.GRPCAddr, cfg.Server.HealthAddr = "", "", ""
	})
	if err != nil {
		return err
	}
	if err := app.Start(ctx); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, app.Shutdown(context.Background())) }()
	res, err := app.Invoke(ctx, request("ledger", args[0], args[1]))
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	server := &http.Server{Handler: app.HTTPHandler(), ReadHeaderTimeout: time.Second}
	defer server.Close()
	go server.Serve(ln)
	fmt.Printf("%s ", res.GetPayload())
	return callHTTP(ctx, []string{ln.Addr().String(), "ledger", "", ""})
}

func request(namespace, key, amount string) *actor.Request {
	req := &actor.Request{Namespace: namespace, ActorId: actorID, Method: "get"}
	if key != "" {
		req.Method, req.IdempotencyKey, req.Payload = "add", key, []byte(amount)
	}
	return req
}

// callHTTP and callGRPC take ADDRESS NAMESPACE KEY AMOUNT. An empty key reads.
func callHTTP(ctx context.Context, args []string) error {
	in := request(args[1], args[2], args[3])
	url := "http://" + args[0] + "/v1/actors/" + in.Namespace + "/" + strings.ReplaceAll(actorID, ":", "%3A") + "/" + in.Method
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(args[3]))
	if err != nil {
		return err
	}
	req.Header.Set("Idempotency-Key", in.IdempotencyKey)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", res.StatusCode)
	}
	report(body, res.Header.Get("X-Actor-Provisional"))
	return nil
}

func callGRPC(ctx context.Context, args []string) error {
	conn, err := dial(args[0])
	if err != nil {
		return err
	}
	defer conn.Close()
	res, err := actorv1.NewActorServiceClient(conn).Invoke(ctx, request(args[1], args[2], args[3]))
	if err != nil {
		return err
	}
	report(res.Payload, res.Metadata["provisional"])
	return nil
}

func report(payload []byte, provisional string) {
	if provisional == "true" {
		fmt.Printf("%s provisional\n", payload)
		return
	}
	fmt.Printf("%s\n", payload)
}

func dial(address string) (*grpc.ClientConn, error) {
	return grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

// follow stays connected across server replacements and prints each applied
// event as "sequence amount". It exits if one is missing or refused.
func follow(ctx context.Context, args []string) error {
	conn, err := dial(args[0])
	if err != nil {
		return err
	}
	defer conn.Close()
	client := actorv1.NewActorServiceClient(conn)
	var cursor actor.Cursor
	for ctx.Err() == nil {
		stream, err := client.Stream(ctx, grpc.WaitForReady(true))
		if err == nil {
			err = stream.Send(&actor.Frame{Namespace: "ledger", ActorId: actorID, Type: "subscribe", AfterSeq: uint64(cursor)})
		}
		for err == nil {
			var frame *actor.Frame
			if frame, err = stream.Recv(); err != nil {
				break
			}
			if frame.Type == "subscribed" {
				fmt.Printf("subscribed after %d\n", cursor)
				continue
			}
			if err := cursor.Apply(frame, func(f *actor.Frame) error {
				_, err := fmt.Printf("%d %s\n", f.Seq, f.Payload)
				return err
			}); err != nil {
				return err
			}
		}
		log.Printf("disconnected: %v", err)
		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
		}
	}
	return nil
}
