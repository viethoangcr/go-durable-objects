//go:build unix

package godo

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

func TestAppLeaseWatchdog(t *testing.T) {
	if mode := os.Getenv("GODO_TEST_WATCHDOG"); mode != "" {
		appWatchdogChild(t, mode)
		return
	}
	for _, mode := range []string{"stalled", "cleanup", "paused", "scheduler", "drain"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAppLeaseWatchdog$")
			cmd.Env = append(os.Environ(), "GODO_TEST_WATCHDOG="+mode, "GORACE=atexit_sleep_ms=0")
			cmd.Stderr = os.Stderr
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			s := bufio.NewScanner(out)
			if !s.Scan() || s.Text() != mode {
				cancel()
				t.Fatal("watchdog not armed", s.Text(), cmd.Wait())
			}
			start := time.Now()
			if mode == "paused" || mode == "scheduler" {
				time.Sleep(800 * time.Millisecond)
				if err := cmd.Process.Signal(syscall.SIGCONT); err != nil {
					t.Error(err)
				}
				start = time.Now()
			}
			err = cmd.Wait()
			elapsed := time.Since(start)
			want := 1
			if mode == "drain" {
				want = 0
			}
			if cmd.ProcessState.ExitCode() != want || elapsed > 2*time.Second ||
				mode == "stalled" && elapsed < 500*time.Millisecond {
				t.Fatalf("want exit %d, got %v after %v (%v)", want, cmd.ProcessState, elapsed, err)
			}
			t.Logf("exit %d after %v", want, elapsed)
		})
	}
}

func appWatchdogChild(t *testing.T, mode string) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	app := &App{
		cfg:    Config{Server: ServerOptions{OnLeaseLoss: func() { os.Exit(1) }}},
		failed: make(chan struct{}),
	}
	done := make(chan struct{})
	armed := make(chan struct{})
	start := time.Now()
	ttl := 20 * time.Second
	if mode == "scheduler" {
		ttl = 200 * time.Millisecond
	}
	reads := 0
	deadline := func() time.Time {
		reads++
		if reads == 1 {
			close(armed)
		}
		if mode == "cleanup" {
			return start.Add(15 * time.Second)
		}
		if mode == "scheduler" {
			return time.Now().Add(300 * time.Millisecond)
		}
		if mode == "stalled" && reads > 1 {
			// One renewal advanced the deadline, then the keeper hung.
			return start.Add(600 * time.Millisecond)
		}
		return start.Add(300 * time.Millisecond)
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		app.watchLease(ctx, done, deadline, ttl)
	}()
	<-armed
	if mode == "drain" {
		cancel()
		close(done)
		<-stopped
		fmt.Println(mode)
		return
	}
	fmt.Println(mode)
	switch mode {
	case "cleanup":
		close(done)
	case "paused", "scheduler":
		if err := syscall.Kill(os.Getpid(), syscall.SIGSTOP); err != nil {
			panic(err)
		}
	}
	// Simulate a non-cooperative shutdown hook.
	time.Sleep(time.Minute)
}
