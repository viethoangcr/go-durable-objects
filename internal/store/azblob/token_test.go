package azblob

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestTokenFirstCallersShareOneFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		s := NewTokenSource(func(ctx context.Context) (string, time.Time, error) {
			calls++
			select {
			case <-time.After(5 * time.Second):
				return "t", time.Now().Add(time.Hour), nil
			case <-ctx.Done():
				return "", time.Time{}, ctx.Err()
			}
		})
		// The caller that starts the fetch gives up; the others still get its result.
		impatient, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := s.get(impatient); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("impatient caller: %v", err)
			}
		})
		synctest.Wait()
		for range 100 {
			wg.Go(func() {
				if token, err := s.get(t.Context()); token != "t" || err != nil {
					t.Errorf("got %q, %v", token, err)
				}
			})
		}
		wg.Wait()
		if calls != 1 {
			t.Fatalf("%d fetches, want 1", calls)
		}
	})
}

// Lease renewals have seconds to finish: a valid token must never wait for the
// next one, and a failing hook must not matter until the token expires.
func TestTokenRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		down := errors.New("identity service down")
		calls, running := 0, 0
		var fail error
		token := "old"
		s := NewTokenSource(func(context.Context) (string, time.Time, error) {
			calls++
			if running++; running > 1 {
				t.Error("concurrent hook calls")
			}
			defer func() { running-- }()
			time.Sleep(10 * time.Second)
			return token, time.Now().Add(time.Hour), fail
		})
		get := func(want string, wantErr error, wantCalls int) {
			t.Helper()
			before := time.Now()
			got, err := s.get(t.Context())
			waited := time.Since(before)
			synctest.Wait()
			if got != want || !errors.Is(err, wantErr) {
				t.Fatalf("at %v: got %q, %v; want %q, %v", before.Sub(start), got, err, want, wantErr)
			}
			if want == "old" && calls > 1 && waited != 0 {
				t.Fatalf("at %v: waited %v with a valid token", before.Sub(start), waited)
			}
			if calls != wantCalls {
				t.Fatalf("at %v: %d fetches, want %d", before.Sub(start), calls, wantCalls)
			}
		}
		sleep := func(d time.Duration) {
			time.Sleep(d)
			synctest.Wait()
		}
		get("old", nil, 1) // expires 1h10s after the start
		sleep(54 * time.Minute)
		get("old", nil, 1)

		fail = down
		sleep(2 * time.Minute)
		get("old", nil, 2)
		get("old", nil, 2) // the refresh is still running
		sleep(39 * time.Second)
		get("old", nil, 2) // failed 29s ago
		sleep(time.Second)
		get("old", nil, 3)

		sleep(time.Until(start.Add(time.Hour + 10*time.Second)))
		get("", down, 4)
		get("", down, 4) // no new call within a second of a failure
		fail, token = nil, "new"
		sleep(time.Second)
		get("new", nil, 5)
	})
}

// A write that never got a token was never sent. Reporting it as unknown or
// throttled would start a readback or tell callers to back off.
func TestNoTokenSendsNothing(t *testing.T) {
	down := errors.New("identity service down")
	for name, hook := range map[string]func(context.Context) (string, time.Time, error){
		"error":           func(context.Context) (string, time.Time, error) { return "LEAK", time.Now().Add(time.Hour), down },
		"empty":           func(context.Context) (string, time.Time, error) { return "", time.Now().Add(time.Hour), nil },
		"line break":      func(context.Context) (string, time.Time, error) { return "LEAK\n", time.Now().Add(time.Hour), nil },
		"no expiry":       func(context.Context) (string, time.Time, error) { return "LEAK", time.Time{}, nil },
		"already expired": func(context.Context) (string, time.Time, error) { return "LEAK", time.Now(), nil },
		"panic":           func(context.Context) (string, time.Time, error) { panic("LEAK") },
		"exits": func(context.Context) (string, time.Time, error) {
			runtime.Goexit()
			return "", time.Time{}, nil
		},
		"ignores context": func(context.Context) (string, time.Time, error) {
			time.Sleep(time.Minute)
			return "", time.Time{}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, err := New(Config{Account: "a", Container: "c", Token: NewTokenSource(hook)})
				if err != nil {
					t.Fatal(err)
				}
				requests := 0
				c.httpClient.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
					requests++
					return httptest.NewRecorder().Result(), nil
				})
				start := time.Now()
				_, applied, err := store.PutIfSettled(t.Context(), c, "k", []byte("1"), "")
				if applied || err == nil || requests != 0 ||
					errors.Is(err, store.ErrOutcomeUnknown) || errors.Is(err, store.ErrThrottled) {
					t.Fatalf("applied=%v after %d requests: %v", applied, requests, err)
				}
				if strings.Contains(err.Error(), "LEAK") || name == "error" && !errors.Is(err, down) {
					t.Fatalf("got error %q", err)
				}
				if waited := time.Since(start); waited > 30*time.Second {
					t.Fatalf("waited %v", waited)
				}
				time.Sleep(time.Minute) // let the hook that ignores its context end
				synctest.Wait()
				if c.tokens.call != nil {
					t.Fatal("the hook is never called again")
				}
			})
		})
	}
}
