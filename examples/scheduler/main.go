// Command scheduler runs one-time and cron jobs. Each job is an actor, and its alarm
// starts the runs.
package main

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	_ "time/tzdata" // time zones also work in an image without them

	godo "github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/godotest"

	"github.com/viethoangcr/go-durable-objects/examples/scheduler/internal/actors/job"
)

func main() {
	local := flag.Bool("local", false, "development only: lose all state at process exit")
	addr := flag.String("http", "127.0.0.1:8080", "HTTP listen address")
	target := flag.String("webhook", "", "URL that receives each run as a POST; empty only logs the runs")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *local, *addr, *target); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, local bool, addr, target string) error {
	if local {
		// Alarms need object storage, so godo.LocalConfig rejects them. Run a bucket here.
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		defer ln.Close()
		go func() { _ = http.Serve(ln, godotest.NewBucket()) }()
		for name, value := range map[string]string{
			"BUCKET_URL": "s3://local/scheduler", "AWS_ENDPOINT_URL_S3": "http://" + ln.Addr().String(), "AWS_REGION": "local",
			"AWS_ACCESS_KEY_ID": "local", "AWS_SECRET_ACCESS_KEY": "local",
		} {
			if err := os.Setenv(name, value); err != nil {
				return err
			}
		}
	}
	cfg, err := godo.ConfigFromEnv()
	if err != nil {
		return err
	}
	cfg.Alarms.Enabled = true
	cfg.Server.HTTPAddr = addr
	cfg.Server.GRPCAddr = "" // HTTP only
	cfg.Server.HealthAddr = ""
	app, err := godo.New(cfg)
	if err != nil {
		return err
	}
	work := logTask
	if target != "" {
		work = webhook(target)
	}
	if err := app.Register(job.Namespace, job.Definition(app.Invoke, work)); err != nil {
		return err
	}
	if err := app.Start(ctx); err != nil {
		return err
	}
	log.Printf("listening on http://%s", app.HTTPAddr())
	err = app.Run(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		// Admitted turns are still draining; exiting now would interrupt them.
		return errors.Join(err, app.Shutdown(context.Background()))
	}
	return err
}

func logTask(_ context.Context, t job.Task) error {
	log.Printf("run %s: %s", t.ID, t.Payload)
	return nil
}

// client follows no redirects: after most of them it would send a GET without the run,
// and a 200 answer to that would look like success.
var client = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

// webhook sends every run to one URL that the operator chose. If callers could choose
// it, they could reach services inside your network.
func webhook(target string) job.Run {
	return func(ctx context.Context, t job.Task) error {
		body, err := json.Marshal(t)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
		if err != nil {
			return errors.New("invalid webhook URL")
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			// The job saves the error: leave out the URL, which may hold a secret.
			if e, ok := errors.AsType[*url.Error](err); ok {
				return e.Err
			}
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			return fmt.Errorf("webhook returned %s", resp.Status)
		}
		return nil
	}
}
