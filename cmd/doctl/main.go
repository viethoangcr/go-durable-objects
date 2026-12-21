// Command doctl exports published actor history without acquiring ownership.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/internal/config"
	"github.com/viethoangcr/go-durable-objects/internal/version"
)

const usage = "doctl export <ns> <actor_id> [--at-time <rfc3339> | --at-txid <n>] -o out.sqlite"

func main() {
	if len(os.Args) == 2 && (os.Args[1] == "version" || os.Args[1] == "--version" || os.Args[1] == "-version") {
		fmt.Println(version.String())
		return
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func parse(args []string) (actor.Key, durable.Point, string, error) {
	var key actor.Key
	var at durable.Point
	if len(args) < 3 || args[0] != "export" || args[1] == "" || args[2] == "" {
		return key, at, "", errors.New(usage)
	}
	key = actor.Key{Namespace: args[1], ID: args[2]}
	flags := flag.NewFlagSet("export", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var output string
	flags.Func("o", "new SQLite file", func(path string) error {
		if output != "" || path == "" {
			return errors.New(usage)
		}
		output = path
		return nil
	})
	flags.Func("at-txid", "decimal published TXID", func(raw string) error {
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || n == 0 || at != (durable.Point{}) {
			return errors.New(usage)
		}
		at.TXID = ltx.TXID(n)
		return nil
	})
	flags.Func("at-time", "RFC3339 publication time", func(raw string) error {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil || t.IsZero() || at != (durable.Point{}) {
			return errors.New(usage)
		}
		at.Time = t
		return nil
	})
	if flags.Parse(args[3:]) != nil || flags.NArg() != 0 || output == "" {
		return key, at, "", errors.New(usage)
	}
	return key, at, output, nil
}

func run(ctx context.Context, args []string) error {
	key, at, path, err := parse(args)
	if err != nil {
		return err
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	sc := config.LoadStore(cfg.Bucket)
	dc := durable.Config{
		Store: durable.StoreConfig{
			Scheme:             sc.Scheme,
			Endpoint:           sc.Endpoint,
			Region:             sc.Region,
			Bucket:             sc.Bucket,
			Prefix:             sc.Prefix,
			Account:            sc.Account,
			AccessKeyID:        sc.AccessKeyID,
			SecretAccessKey:    sc.SecretAccessKey,
			SessionToken:       sc.SessionToken,
			BearerToken:        sc.BearerToken,
			VirtualHostedStyle: sc.VirtualHostedStyle,
		},
	}
	head, err := durable.Export(ctx, dc, key, at, path)
	if err != nil {
		return err
	}
	fmt.Printf("exported TXID %d schema %d to %s\n", uint64(head.Pos.TXID), head.Schema, path)
	return nil
}
