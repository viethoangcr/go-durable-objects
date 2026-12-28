//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/examples/demo"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/azblob"
)

const (
	azuriteImage     = "mcr.microsoft.com/azure-storage/azurite:3.35.0@sha256:647c63a91102a9d8e8000aab803436e1fc85fbb285e7ce830a82ee5d6661cf37"
	azuriteAccount   = "devstoreaccount1"
	azuriteKey       = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
	azuriteContainer = "godo-integration"
)

func startAzurite(t *testing.T) string {
	t.Helper()
	ctx := t.Context()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        azuriteImage,
			ExposedPorts: []string{"10000/tcp"},
			Cmd:          []string{"azurite-blob", "--blobHost", "0.0.0.0", "--blobPort", "10000", "--skipApiVersionCheck", "--silent"},
			WaitingFor:   wait.ForListeningPort("10000/tcp").WithStartupTimeout(60 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("start Azurite: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("terminate Azurite: %v", err)
		}
	})
	port, err := container.MappedPort(ctx, "10000/tcp")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := fmt.Sprintf("http://127.0.0.1:%s/%s", port.Port(), azuriteAccount)
	createAzuriteContainer(t, ctx, endpoint, azuriteContainer)
	createAzuriteContainer(t, ctx, endpoint, azuriteAccount)
	return endpoint
}

func createAzuriteContainer(t *testing.T, ctx context.Context, endpoint, name string) {
	t.Helper()
	rawKey, err := base64.StdEncoding.DecodeString(azuriteKey)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint+"/"+name+"?restype=container", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("x-ms-date", time.Now().UTC().Format(http.TimeFormat))
	req.Header.Set("x-ms-version", azblob.APIVersion)
	var msHeaders []string
	for k, vals := range req.Header {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "x-ms-") {
			msHeaders = append(msHeaders, lk+":"+strings.Join(vals, ","))
		}
	}
	sort.Strings(msHeaders)
	canonResource := "/" + azuriteAccount + req.URL.EscapedPath() + "\nrestype:container"
	stringToSign := strings.Join([]string{
		req.Method, "", "", "", "", "", "", "", "", "", "", "",
		strings.Join(msHeaders, "\n"),
		canonResource,
	}, "\n")
	mac := hmac.New(sha256.New, rawKey)
	mac.Write([]byte(stringToSign))
	sig := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	req.Header.Set("Authorization", "SharedKey "+azuriteAccount+":"+sig)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("create Azurite container %q: %v", name, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create Azurite container %q: status %d", name, resp.StatusCode)
	}
}

func TestAzureDurableIntegration(t *testing.T) {
	endpoint := startAzurite(t)

	t.Run("contract", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		c, err := azblob.New(azblob.Config{
			Endpoint:   endpoint,
			Account:    azuriteAccount,
			Container:  azuriteContainer,
			Prefix:     "contract/v1/",
			AccountKey: azuriteKey,
		})
		if err != nil {
			t.Fatal(err)
		}

		v1, ok, err := c.PutIfAbsent(ctx, "data/do/item", []byte("one"))
		if err != nil || !ok || !strings.HasPrefix(v1, `"`) {
			t.Fatalf("PutIfAbsent create: v=%q ok=%v err=%v", v1, ok, err)
		}
		if _, ok, err := c.PutIfAbsent(ctx, "data/do/item", []byte("two")); err != nil || ok {
			t.Fatalf("PutIfAbsent duplicate: ok=%v err=%v", ok, err)
		}
		if _, ok, err := c.PutIfMatch(ctx, "data/do/item", []byte("two"), `"0x0"`); err != nil || ok {
			t.Fatalf("PutIfMatch stale: ok=%v err=%v", ok, err)
		}
		v2, ok, err := c.PutIfMatch(ctx, "data/do/item", []byte("two"), v1)
		if err != nil || !ok || v2 == v1 || !strings.HasPrefix(v2, `"`) {
			t.Fatalf("PutIfMatch matching: v2=%q ok=%v err=%v", v2, ok, err)
		}
		got, gv, err := c.Get(ctx, "data/do/item")
		if err != nil || !bytes.Equal(got, []byte("two")) || gv != v2 {
			t.Fatalf("Get: got=%q v=%q err=%v", got, gv, err)
		}
		if _, _, err := c.Get(ctx, "data/do/missing"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("Get missing: got err=%v, want ErrNotFound", err)
		}
		if _, ok, err := c.PutIfAbsent(ctx, "data/do/item2", []byte("three")); err != nil || !ok {
			t.Fatalf("PutIfAbsent item2: ok=%v err=%v", ok, err)
		}
		items, err := c.List(ctx, "data/do/")
		if err != nil || len(items) != 2 {
			t.Fatalf("List: items=%v err=%v", items, err)
		}
		var walked int
		if err := c.Walk(ctx, "data/do/", func(store.ObjectMeta) error {
			walked++
			return store.ErrStopWalk
		}); err != nil || walked != 1 {
			t.Fatalf("Walk stop: walked=%d err=%v", walked, err)
		}
		if err := c.DeleteImmutable(ctx, "data/do/item"); err != nil {
			t.Fatalf("DeleteImmutable data key: %v", err)
		}
		id := store.NewID()
		if err := c.DeleteImmutable(ctx, "meta/nodes/"+id.String()+".json"); err == nil {
			t.Fatal("expected live heartbeat .json delete to be rejected")
		}

		// Container name equals storage account name.
		same, err := azblob.New(azblob.Config{
			Endpoint:   endpoint,
			Account:    azuriteAccount,
			Container:  azuriteAccount,
			Prefix:     "same/v1/",
			AccountKey: azuriteKey,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := same.PutIfAbsent(ctx, "data/do/same", []byte("ok")); err != nil || !ok {
			t.Fatalf("same-name container PutIfAbsent: ok=%v err=%v", ok, err)
		}
		if body, _, err := same.Get(ctx, "data/do/same"); err != nil || string(body) != "ok" {
			t.Fatalf("same-name container Get: body=%q err=%v", body, err)
		}
		if sameItems, err := same.List(ctx, "data/do/"); err != nil || len(sameItems) != 1 {
			t.Fatalf("same-name container List: items=%v err=%v", sameItems, err)
		}
		if err := same.DeleteImmutable(ctx, "data/do/same"); err != nil {
			t.Fatalf("same-name container DeleteImmutable: %v", err)
		}
	})

	t.Run("durable", func(t *testing.T) {
		t.Parallel()
		runDurableIntegration(t, "", func(prefix string) durable.StoreConfig {
			return durable.AzureBlobConfig{
				Endpoint:   endpoint,
				Account:    azuriteAccount,
				Container:  azuriteContainer,
				Prefix:     prefix,
				AccountKey: azuriteKey,
			}
		}, func(ctx context.Context, prefix string) ([]store.ObjectMeta, error) {
			c, err := azblob.New(azblob.Config{
				Endpoint:   endpoint,
				Account:    azuriteAccount,
				Container:  azuriteContainer,
				Prefix:     prefix,
				AccountKey: azuriteKey,
			})
			if err != nil {
				return nil, err
			}
			return c.List(ctx, "")
		})
	})

	t.Run("crash_recovery", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		const prefix = "crash/v1/"
		cfg := durable.Config{
			Store: durable.AzureBlobConfig{
				Endpoint:   endpoint,
				Account:    azuriteAccount,
				Container:  azuriteContainer,
				Prefix:     prefix,
				AccountKey: azuriteKey,
			},
			LeaseTTL: 15 * time.Second,
		}
		opts := func() actor.Options {
			return actor.Options{
				BucketPrefix: prefix,
				Dir:          t.TempDir(),
				Durability: actor.DurabilityOptions{
					OpenFresh:         true,
					LeaseBoundedReads: true,
				},
			}
		}
		reg := demo.Registry()
		pub1, err := durable.Open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		manager1, err := actor.NewManager(reg, pub1, opts())
		if err != nil {
			pub1.Close()
			t.Fatal(err)
		}
		for _, tc := range []struct{ key, want string }{{"k1", "1"}, {"k2", "2"}} {
			resp, err := manager1.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "demo", Method: "increment", IdempotencyKey: tc.key})
			if err != nil || string(resp.GetPayload()) != tc.want {
				t.Fatalf("increment %s: got %q, %v; want %q", tc.key, resp.GetPayload(), err, tc.want)
			}
		}
		// Close publisher before manager so lease renewal stops without releasing leader.json.
		pub1.Close()
		manager1.Close()

		pub2, err := durable.Open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer pub2.Close()
		manager2, err := actor.NewManager(reg, pub2, opts())
		if err != nil {
			t.Fatal(err)
		}
		defer manager2.Close()

		if _, err := manager2.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "demo", Method: "get"}); err == nil {
			t.Fatal("first observation of the crashed owner must not take over")
		}

		deadline := time.Now().Add(30 * time.Second)
		var resp *actor.Response
		for {
			resp, err = manager2.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "demo", Method: "get"})
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for takeover after crash: %v", err)
			}
			time.Sleep(250 * time.Millisecond)
		}
		if string(resp.GetPayload()) != "2" {
			t.Fatalf("recovered value: got %q, want %q", resp.GetPayload(), "2")
		}
		resp, err = manager2.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "demo", Method: "increment", IdempotencyKey: "k1"})
		if err != nil || string(resp.GetPayload()) != "1" {
			t.Fatalf("replay k1: got %q, %v; want %q", resp.GetPayload(), err, "1")
		}
		resp, err = manager2.Invoke(ctx, &actor.Request{Namespace: "counter", ActorId: "demo", Method: "increment", IdempotencyKey: "k3"})
		if err != nil || string(resp.GetPayload()) != "3" {
			t.Fatalf("increment k3: got %q, %v; want %q", resp.GetPayload(), err, "3")
		}

		exported := filepath.Join(t.TempDir(), "counter.sqlite")
		head, err := durable.Export(ctx, cfg, actor.Key{Namespace: "counter", ID: "demo"}, durable.Point{}, exported)
		if err != nil || head.Pos.TXID == 0 {
			t.Fatalf("export: %v %v", head, err)
		}
		db, err := sql.Open("sqlite3", exported)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var value int64
		if err := db.QueryRowContext(ctx, "SELECT n FROM counter").Scan(&value); err != nil || value != 3 {
			t.Fatalf("exported counter value: %d %v", value, err)
		}
	})
}
