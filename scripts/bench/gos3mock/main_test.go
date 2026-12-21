package main

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStoreCRUDAndCAS(t *testing.T) {
	s := newStoreServer()
	srv := httptest.NewServer(http.HandlerFunc(s.handleS3))
	defer srv.Close()
	c := srv.Client()

	resp, err := c.Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET / status = %d, want 404", resp.StatusCode)
	}

	keyURL := srv.URL + s3Prefix + "proof-bucket/v1/actors/a/leader.json"
	resp, err = c.Get(keyURL)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound || !strings.Contains(string(body), "<Code>NoSuchKey</Code>") {
		t.Fatalf("missing GET status=%d body=%s", resp.StatusCode, body)
	}

	req, _ := http.NewRequest(http.MethodPut, keyURL, bytes.NewReader([]byte("v1")))
	req.Header.Set("If-None-Match", "*")
	resp, err = c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PutIfAbsent status = %d, want 200", resp.StatusCode)
	}
	etag1 := resp.Header.Get("ETag")
	if !strings.HasPrefix(etag1, `"`) || !strings.HasSuffix(etag1, `"`) {
		t.Fatalf("bad etag %q", etag1)
	}

	req, _ = http.NewRequest(http.MethodPut, keyURL, bytes.NewReader([]byte("v1b")))
	req.Header.Set("If-None-Match", "*")
	resp, err = c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusPreconditionFailed || !strings.Contains(string(body), "PreconditionFailed") {
		t.Fatalf("dup PutIfAbsent status=%d body=%s", resp.StatusCode, body)
	}

	req, _ = http.NewRequest(http.MethodPut, keyURL, bytes.NewReader([]byte("v2")))
	req.Header.Set("If-Match", `"stale"`)
	resp, err = c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("stale PutIfMatch status = %d, want 412", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodPut, keyURL, bytes.NewReader([]byte("v2")))
	req.Header.Set("If-Match", etag1)
	resp, err = c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PutIfMatch status = %d, want 200", resp.StatusCode)
	}
	etag2 := resp.Header.Get("ETag")
	if etag2 == etag1 {
		t.Fatalf("etag did not advance: %q", etag2)
	}

	resp, err = c.Get(keyURL)
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "v2" || resp.Header.Get("ETag") != etag2 {
		t.Fatalf("GET status=%d body=%q etag=%q", resp.StatusCode, body, resp.Header.Get("ETag"))
	}

	req, _ = http.NewRequest(http.MethodHead, keyURL, nil)
	resp, err = c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("ETag") != etag2 {
		t.Fatalf("HEAD status=%d etag=%q", resp.StatusCode, resp.Header.Get("ETag"))
	}

	req, _ = http.NewRequest(http.MethodDelete, keyURL, nil)
	resp, err = c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE status=%d, want 204", resp.StatusCode)
	}
	resp, err = c.Get(keyURL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after DELETE status=%d, want 404", resp.StatusCode)
	}
}

func TestListObjectsV2Pagination(t *testing.T) {
	s := newStoreServer()
	srv := httptest.NewServer(http.HandlerFunc(s.handleS3))
	defer srv.Close()
	c := srv.Client()

	for i := range 5 {
		u := fmt.Sprintf("%s%sproof-bucket/v1/meta/nodes/n%d.json", srv.URL, s3Prefix, i)
		req, _ := http.NewRequest(http.MethodPut, u, bytes.NewReader([]byte("{}")))
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT n%d status=%d", i, resp.StatusCode)
		}
	}

	var got []string
	token := ""
	for {
		u := srv.URL + s3Prefix + "proof-bucket?list-type=2&prefix=v1/meta/nodes/&max-keys=2"
		if token != "" {
			u += "&continuation-token=" + token
		}
		resp, err := c.Get(u)
		if err != nil {
			t.Fatal(err)
		}
		var page listBucketResult
		err = xml.NewDecoder(resp.Body).Decode(&page)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range page.Contents {
			got = append(got, item.Key)
		}
		if !page.IsTruncated {
			break
		}
		token = page.NextContinuationToken
	}
	if len(got) != 5 {
		t.Fatalf("got %d keys (%v), want 5", len(got), got)
	}
}

func TestNetemAndAdminReset(t *testing.T) {
	s := newStoreServer()
	cfg := netemConfig{
		Enabled: true,
		Profile: "s3_same_region",
		Seed:    42,
		Ops: map[string]opSpec{
			"GET":  {P50MS: 25, P95MS: 45, MaxMS: 250},
			"PUT":  {P50MS: 35, P95MS: 95, MaxMS: 400},
			"LIST": {P50MS: 55, P95MS: 140, MaxMS: 600},
		},
	}
	s.netem.configure(cfg)
	for range 2000 {
		_ = s.netem.sampleDelay("GET")
		_ = s.netem.sampleDelay("PUT")
		_ = s.netem.sampleDelay("LIST")
	}
	st := s.netem.stats()
	if st.AvgDelayByOp["GET"] < 23 || st.AvgDelayByOp["GET"] > 30 {
		t.Fatalf("GET avg delay = %.2fms, want ~26.5ms", st.AvgDelayByOp["GET"])
	}
	if st.AvgDelayByOp["PUT"] < 37 || st.AvgDelayByOp["PUT"] > 49 {
		t.Fatalf("PUT avg delay = %.2fms, want ~42ms", st.AvgDelayByOp["PUT"])
	}
	if st.AvgDelayByOp["LIST"] < 52 || st.AvgDelayByOp["LIST"] > 72 {
		t.Fatalf("LIST avg delay = %.2fms, want ~60ms", st.AvgDelayByOp["LIST"])
	}

	ctrl := httptest.NewServer(s.controlHandler())
	defer ctrl.Close()
	data := httptest.NewServer(http.HandlerFunc(s.handleS3))
	defer data.Close()

	req, _ := http.NewRequest(http.MethodPut, data.URL+s3Prefix+"b/k", bytes.NewReader([]byte("abc")))
	resp, err := data.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	resp, err = ctrl.Client().Post(ctrl.URL+"/admin/reset", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if out["objects"] != float64(0) {
		t.Fatalf("objects after reset = %v, want 0", out["objects"])
	}
	if s.netem.stats().RequestsByOp["GET"] != 0 {
		t.Fatalf("netem stats not cleared on reset: %+v", s.netem.stats())
	}
}
