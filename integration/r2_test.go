//go:build integration

package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/gorilla/websocket"
	_ "github.com/mattn/go-sqlite3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/examples/demo"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/r2"
	"github.com/viethoangcr/go-durable-objects/internal/store/s3store"
	"google.golang.org/protobuf/encoding/protojson"
	"net/http/httptest"
)

const (
	s3MockImage    = "adobe/s3mock:5.2.3@sha256:ab01a6946750f451ca215a47e91030695b260e4003b8a5a6201d25029b8fca92"
	s3MockAccessID = "S3RVER"
	s3MockSecret   = "S3RVER"
	s3MockBucket   = "godo-integration"
)

func startS3Mock(t *testing.T) string {
	t.Helper()
	ctx := t.Context()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        s3MockImage,
			ExposedPorts: []string{"9090/tcp"},
			WaitingFor:   wait.ForHTTP("/").WithPort("9090/tcp").WithStartupTimeout(60 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("start S3Mock: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("terminate S3Mock: %v", err)
		}
	})
	port, err := container.MappedPort(ctx, "9090/tcp")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := fmt.Sprintf("http://127.0.0.1:%s", port.Port())
	client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(endpoint),
		UsePathStyle: true,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: s3MockAccessID, SecretAccessKey: s3MockSecret}, nil
		}),
	})
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(s3MockBucket)}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	return endpoint
}

func TestS3DurableIntegration(t *testing.T) {
	endpoint := startS3Mock(t)

	t.Run("r2", func(t *testing.T) {
		t.Parallel()
		runDurableIntegration(t, "r2-", func(prefix string) durable.StoreConfig {
			return durable.R2Config{
				Endpoint:        endpoint,
				Bucket:          s3MockBucket,
				Prefix:          prefix,
				AccessKeyID:     s3MockAccessID,
				SecretAccessKey: s3MockSecret,
			}
		}, func(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
			client, err := r2.New(endpoint, s3MockBucket, prefix, s3MockAccessID, s3MockSecret)
			if err != nil {
				return nil, err
			}
			return client.List(ctx, "")
		})
	})

	t.Run("s3", func(t *testing.T) {
		t.Parallel()
		runDurableIntegration(t, "s3-", func(prefix string) durable.StoreConfig {
			return durable.S3Config{
				Endpoint:        endpoint,
				Region:          "us-east-1",
				Bucket:          s3MockBucket,
				Prefix:          prefix,
				AccessKeyID:     s3MockAccessID,
				SecretAccessKey: s3MockSecret,
			}
		}, func(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
			client, err := s3store.New(s3store.Config{
				Endpoint:        endpoint,
				Region:          "us-east-1",
				Bucket:          s3MockBucket,
				Prefix:          prefix,
				AccessKeyID:     s3MockAccessID,
				SecretAccessKey: s3MockSecret,
			})
			if err != nil {
				return nil, err
			}
			return client.List(ctx, "")
		})
	})
}

func runDurableIntegration(t *testing.T, prefixBase string, makeStore func(prefix string) durable.StoreConfig, listFn func(context.Context, string) ([]store.ObjectMeta, error)) {
	t.Helper()
	for _, tc := range []struct {
		name   string
		format durable.FormatConfig
	}{
		{"journal", durable.FormatConfig{}},
		{"external-deltas", durable.FormatConfig{DisableInline: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			prefix := prefixBase + tc.name + "/v1/"
			cfg := durable.Config{
				Store:    makeStore(prefix),
				LeaseTTL: 20 * time.Second,
				Format:   tc.format,
			}
			reg := demo.Registry()
			demo.EnableAlarms(reg)
			var pub *durable.Publisher
			var manager *actor.Manager
			open := func() {
				t.Helper()
				var err error
				pub, err = durable.Open(ctx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				manager, err = actor.NewManager(reg, pub, actor.Options{
					BucketPrefix: prefix,
					Dir:          t.TempDir(),
					Durability: actor.DurabilityOptions{
						OpenFresh:         !tc.format.DisableInline,
						LeaseBoundedReads: !tc.format.DisableInline,
					},
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			closeOpen := func() {
				if manager != nil {
					manager.Close()
					manager = nil
				}
				if pub != nil {
					pub.Close()
					pub = nil
				}
			}
			defer closeOpen()
			call := func(namespace, id, method, key, payload, want string) {
				t.Helper()
				response, err := manager.Invoke(ctx, &actor.Request{
					Namespace: namespace, ActorId: id, Method: method, IdempotencyKey: key, Payload: []byte(payload),
				})
				if err != nil || string(response.GetPayload()) != want {
					t.Fatalf("%s %s %s: got %q, %v; want %q", namespace, id, method, response.GetPayload(), err, want)
				}
			}

			open()
			call("counter", "demo", "increment", "one", "", "1")
			call("counter", "demo", "increment", "two", "", "2")
			call("counter", "demo", "increment", "one", "", "1")
			call("counter", "demo", "get", "", "", "2")
			call("chatroom", "room", "send_message", "post", "hello", "1")
			call("chatroom", "room", "send_message", "post2", "again", "2")
			call("counter", "demo", "set_alarm", "wake", `{"at_ms":1}`, "")
			call("counter", "demo", "get_alarm", "", "", "1")

			objects, err := listFn(ctx, prefix)
			if err != nil {
				t.Fatal(err)
			}
			var leader, snapshot, delta bool
			for _, object := range objects {
				leader = leader || strings.HasPrefix(object.Key, "meta/do/") && strings.HasSuffix(object.Key, "/leader.json")
				if strings.HasPrefix(object.Key, "data/do/") && strings.HasSuffix(object.Key, ".ltx") {
					first := strings.Contains(object.Key, "/snapshot/")
					snapshot, delta = snapshot || first, delta || !first
				}
			}
			// By default, small deltas are kept inside the manifest.
			if !leader || !snapshot || delta != tc.format.DisableInline {
				t.Fatalf("unexpected bucket layout: leader=%v snapshot=%v delta=%v objects=%v", leader, snapshot, delta, objects)
			}
			closeOpen()

			open()
			call("counter", "demo", "get", "", "", "2")
			call("counter", "demo", "increment", "one", "", "1")
			call("counter", "demo", "increment", "three", "", "3")
			call("chatroom", "room", "send_message", "post", "hello", "1")

			run, stop := context.WithTimeout(ctx, 15*time.Second)
			done := make(chan struct{})
			go func() {
				defer close(done)
				pub.RunAlarms(run, manager, reg, nil)
			}()
			for {
				response, err := manager.Invoke(run, &actor.Request{Namespace: "counter", ActorId: "demo", Method: "get_alarm"})
				if err != nil {
					t.Fatal(err)
				}
				if len(response.Payload) == 0 {
					break
				}
				time.Sleep(30 * time.Millisecond)
			}
			stop()
			<-done
			call("counter", "demo", "set_alarm", "wake", `{"at_ms":1}`, "")
			call("counter", "demo", "get_alarm", "", "", "")
			call("counter", "demo", "get", "", "", "4")

			web := httptest.NewServer(actor.Server{Manager: manager}.HTTP())
			defer web.Close()
			ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(web.URL, "http")+"/v1/actors/chatroom/room/ws", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer ws.Close()
			ws.SetReadDeadline(time.Now().Add(10 * time.Second))
			if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribe","afterSeq":"0"}`)); err != nil {
				t.Fatal(err)
			}
			read := func(kind string, seq uint64, payload string) {
				t.Helper()
				_, data, err := ws.ReadMessage()
				frame := new(actor.Frame)
				if err != nil || protojson.Unmarshal(data, frame) != nil || frame.Type != kind || frame.Seq != seq || string(frame.Payload) != payload {
					t.Fatalf("frame: %s %v", data, err)
				}
			}
			read("subscribed", 0, "")
			read("message.created", 1, "hello")
			read("message.created", 2, "again")

			exported := filepath.Join(t.TempDir(), "room.sqlite")
			head, err := durable.Export(ctx, cfg, actor.Key{Namespace: "chatroom", ID: "room"}, durable.Point{}, exported)
			if err != nil || head.Pos.TXID == 0 {
				t.Fatalf("export: %v %v", head, err)
			}
			db, err := sql.Open("sqlite3", exported)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var bodies string
			if err := db.QueryRowContext(ctx, "SELECT group_concat(body, ',') FROM (SELECT body FROM messages ORDER BY seq)").Scan(&bodies); err != nil || bodies != "hello,again" {
				t.Fatalf("exported messages: %q %v", bodies, err)
			}
			var requests int
			if err := db.QueryRowContext(ctx, "SELECT count(*) FROM _do_requests").Scan(&requests); err != nil || requests < 2 {
				t.Fatalf("exported idempotency rows: %d %v", requests, err)
			}

			key := actor.Key{Namespace: "counter", ID: "demo"}
			generation, err := pub.Generation(ctx, key)
			if err != nil || !manager.Evict(key) {
				t.Fatal("before deletion", err)
			}
			if err := pub.DeleteAll(ctx, key, generation); err != nil {
				t.Fatal(err)
			}
			call("counter", "demo", "get", "", "", "0")
			if err := pub.DeleteAll(ctx, key, generation); !errors.Is(err, durable.ErrFenced) {
				t.Fatal("stale deletion", err)
			}
			call("counter", "demo", "increment", "fresh", "", "1")
			next, err := pub.Generation(ctx, key)
			if err != nil || next == generation {
				t.Fatalf("generation after delete: %v %v", next, err)
			}
			closeOpen()
		})
	}
}
