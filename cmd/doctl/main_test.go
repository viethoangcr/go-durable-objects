package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/viethoangcr/go-durable-objects/godotest"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestExportArguments(t *testing.T) {
	for _, raw := range []string{"", "show x y -o z", "export x y", "export x y -o z extra", "export x y -o a -o b",
		"export x y --at-txid 0 -o z", "export x y --at-txid -1 -o z", "export x y --at-time yesterday -o z",
		"export x y --at-time 2026-12-14T01:02:03Z --at-txid 3 -o z", "export x y --at-txid 4 --at-txid 5 -o z"} {
		if _, _, _, err := parse(strings.Fields(raw)); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
	key, at, path, err := parse(strings.Fields("export room a/b -o db.sqlite --at-txid 17"))
	if err != nil || key.Namespace != "room" || key.ID != "a/b" || at.TXID != 17 || path != "db.sqlite" {
		t.Fatalf("bad export: %v %v %q %v", key, at, path, err)
	}
	_, at, _, err = parse(strings.Fields("export room a/b --at-time 2026-12-14T03:00:00.123456789+07:00 -o db.sqlite"))
	if err != nil || at.Time.Nanosecond() != 123456789 {
		t.Fatal(at, err)
	}
}

// An operator who points doctl at a v0.1.0-rc.1 bucket in the v1 format must see
// the reason, not "not found".
func TestExportRejectsV1(t *testing.T) {
	const manifest = `{"transition_id":"01000000000000000000000000000000","generation":"02000000000000000000000000000000","owner":"00000000000000000000000000000000","epoch":1,"deleted":false,"snapshot":{"operation":"04000000000000000000000000000000","epoch":1,"batch":1,"head":{"Pos":{"TXID":"0000000000000007","PostApplyChecksum":"8000000000000009"},"Schema":1},"ltx_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","parent_sha256":""},"latest":{"operation":"04000000000000000000000000000000","epoch":1,"batch":1,"head":{"Pos":{"TXID":"0000000000000007","PostApplyChecksum":"8000000000000009"},"Schema":1},"ltx_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","parent_sha256":""}}`
	server := httptest.NewServer(godotest.NewBucket())
	defer server.Close()
	key, err := store.NewActorKey("v1/", "counter", "demo")
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, server.URL+"/test/v1/"+key.Leader(), strings.NewReader(manifest))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("If-None-Match", "*")
	res, err := server.Client().Do(req)
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatal(res, err)
	}
	res.Body.Close()
	for name, value := range map[string]string{
		"BUCKET_URL": "s3://test", "AWS_REGION": "us-east-1", "AWS_ENDPOINT_URL_S3": server.URL,
		"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_SESSION_TOKEN": "",
	} {
		t.Setenv(name, value)
	}
	out := filepath.Join(t.TempDir(), "out.sqlite")
	err = run(t.Context(), []string{"export", "counter", "demo", "-o", out})
	if err == nil || !strings.Contains(err.Error(), "unsupported manifest format 0") {
		t.Fatalf("got error %v, want unsupported manifest format 0", err)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatal("rejected export wrote a file", err)
	}
}
