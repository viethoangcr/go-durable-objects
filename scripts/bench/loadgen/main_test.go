package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestLoadgenDistributionsAndVerification(t *testing.T) {
	var mu sync.Mutex
	counts := map[string]int64{}
	idem := map[string]int64{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/actors/counter/"), "/")
		if len(parts) != 2 {
			http.Error(w, "bad path", http.StatusBadRequest)
			return
		}
		actor, method := parts[0], parts[1]
		key := r.Header.Get("Idempotency-Key")
		mu.Lock()
		_, replay := idem[actor+":"+key]
		mu.Unlock()
		if replay || strings.Contains(key, "-warm-") {
			time.Sleep(20 * time.Millisecond) // make warmup and verification measurable
		}
		mu.Lock()
		defer mu.Unlock()
		switch method {
		case "get":
			fmt.Fprintf(w, "%d", counts[actor])
		case "increment":
			if v, ok := idem[actor+":"+key]; ok {
				fmt.Fprintf(w, "%d", v)
				return
			}
			counts[actor]++
			v := counts[actor]
			idem[actor+":"+key] = v
			fmt.Fprintf(w, "%d", v)
		default:
			http.Error(w, "unknown method", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	for _, dist := range []string{"zipf", "tiered", "uniform"} {
		t.Run(dist, func(t *testing.T) {
			res := run(context.Background(), config{
				target:       srv.URL,
				rps:          300,
				duration:     1 * time.Second,
				warmup:       500 * time.Millisecond,
				actors:       1000,
				dist:         dist,
				zipfS:        1.15,
				seed:         42,
				prefix:       "t-" + dist,
				readRatio:    0.7,
				concurrency:  32,
				timeout:      5 * time.Second,
				verifySample: 8,
			})
			if res.OK200 < 150 {
				t.Fatalf("expected >=150 ok requests, got %+v", res)
			}
			if res.ReadsOK == 0 || res.WritesOK == 0 {
				t.Fatalf("expected both reads and writes, got reads=%d writes=%d", res.ReadsOK, res.WritesOK)
			}
			if res.UniqueActorsHit < 5 {
				t.Fatalf("expected multiple actors hit under %s, got %d", dist, res.UniqueActorsHit)
			}
			if !res.VerifyOK || res.VerifiedActors == 0 {
				t.Fatalf("verification failed: %+v", res)
			}
			if res.WarmupElapsedS <= 0 || res.MeasureElapsedS < 1 || res.VerifyElapsedS <= 0 {
				t.Fatalf("implausible phase timings: %+v", res)
			}
			if res.ErrorRatePct != 0 {
				t.Fatalf("expected 0%% error rate, got %.2f%%", res.ErrorRatePct)
			}
		})
	}
}
