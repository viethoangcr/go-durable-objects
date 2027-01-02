// Command booking serves a seat map. It holds a seat while a customer pays, and an
// alarm frees the seat if they do not.
package main

import (
	"context"
	"embed"
	"errors"
	"flag"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	godo "github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/godotest"

	"github.com/viethoangcr/go-durable-objects/examples/booking/internal/actors/booking"
)

//go:embed web
var web embed.FS

func main() {
	local := flag.Bool("local", false, "development only: lose all state at process exit")
	addr := flag.String("http", "127.0.0.1:8080", "HTTP listen address")
	holdFor := flag.Duration("hold", 2*time.Minute, "how long a seat is held for payment")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *local, *addr, *holdFor); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, local bool, addr string, holdFor time.Duration) error {
	if holdFor <= 0 {
		return errors.New("-hold must be positive")
	}
	if local {
		// Alarms need object storage, so godo.LocalConfig rejects them. Run a bucket here.
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		defer ln.Close()
		go func() { _ = http.Serve(ln, godotest.NewBucket()) }()
		for name, value := range map[string]string{
			"BUCKET_URL": "s3://local/booking", "AWS_ENDPOINT_URL_S3": "http://" + ln.Addr().String(), "AWS_REGION": "local",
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
	pages, err := fs.Sub(web, "web")
	if err != nil {
		return err
	}
	cfg.Alarms.Enabled = true
	cfg.Server.HTTPAddr = addr
	cfg.Server.GRPCAddr = "" // HTTP only
	cfg.Server.HealthAddr = ""
	cfg.Server.HTTPWrap = func(api http.Handler) http.Handler {
		mux := http.NewServeMux()
		mux.Handle("/", http.FileServerFS(pages))
		mux.Handle("/v1/", api)
		return mux
	}
	app, err := godo.New(cfg)
	if err != nil {
		return err
	}
	if err := app.Register(booking.Namespace, booking.Definition(holdFor)); err != nil {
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
