package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// faultyCounter serves counters whose increments misbehave as fault says.
func faultyCounter(t *testing.T, fault string) string {
	var mu sync.Mutex
	counts, replies, attempts := map[string]int64{}, map[string]int64{}, map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		actor, method, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/v1/actors/counter/"), "/")
		if method == "get" {
			fmt.Fprint(w, counts[actor])
			return
		}
		key := actor + r.Header.Get("Idempotency-Key")
		attempts[key]++
		_, done := replies[key]
		switch {
		case fault == "reject":
			w.WriteHeader(http.StatusTooManyRequests)
			return
		case fault == "lost replay" && done && strings.Contains(key, "-w-"):
			counts[actor]++
			fmt.Fprint(w, counts[actor])
			return
		case !done:
			counts[actor]++
			if fault == "double" && strings.Contains(key, "-w-") {
				counts[actor]++
			}
			replies[key] = counts[actor]
		}
		if fault == "lost reply" && attempts[key] == 1 && len(replies)%2 == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, replies[key])
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestVerificationDetectsFaults(t *testing.T) {
	for _, tc := range []struct {
		fault     string
		readRatio float64
		ok        bool
	}{
		{"none", 1, true},
		{"reject", 1, false}, // every warmup write failed
		{"none", 0, true},
		{"double", 0, false},
		{"lost reply", 0, true}, // applied, but answered 503
		{"lost replay", 0, false},
	} {
		t.Run(fmt.Sprintf("%s/reads=%v", tc.fault, tc.readRatio), func(t *testing.T) {
			res := run(t.Context(), config{
				target: faultyCounter(t, tc.fault), rps: 500, duration: 300 * time.Millisecond, warmup: time.Second,
				actors: 40, hotActors: 40, dist: "uniform", prefix: "f", readRatio: tc.readRatio,
				concurrency: 8, timeout: 5 * time.Second, verifySample: 8,
			})
			if res.VerifyOK != tc.ok || tc.ok && res.VerifiedActors != 8 {
				t.Fatalf("verified %d actors, ok=%t: %v", res.VerifiedActors, res.VerifyOK, res.VerifyErrors)
			}
		})
	}
}

func TestVerifyActorBoundsAmbiguousWrites(t *testing.T) {
	target := faultyCounter(t, "none")
	client := http.DefaultClient
	for i := range 3 {
		if _, _, _, err := sendOp(t.Context(), client, target, "b-0000", "increment", fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	first := writeSample{key: "0", val: 1}
	for _, tc := range []struct {
		writes, ambiguous int64
		ok                bool
	}{{3, 0, true}, {2, 0, false}, {2, 1, true}, {1, 1, false}, {4, 1, false}} {
		l := actorLedger{writes: tc.writes, ambiguous: tc.ambiguous, first: first, last: first}
		if errs := verifyActor(t.Context(), client, config{target: target, prefix: "b"}, 0, l); (len(errs) == 0) != tc.ok {
			t.Errorf("writes=%d ambiguous=%d: %v", tc.writes, tc.ambiguous, errs)
		}
	}
}

func TestSampleActorsCoversHotAndTail(t *testing.T) {
	ledgers := make([]actorLedger, 1000)
	for i := range ledgers {
		ledgers[i].writes = int64(i % 2) // only odd actors were written
	}
	if got, want := sampleActors(ledgers, 8), []int{1, 3, 5, 7, 255, 503, 751, 999}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if got := sampleActors(ledgers[:6], 8); !slices.Equal(got, []int{1, 3, 5}) {
		t.Fatalf("few actors: %v", got)
	}
}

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
