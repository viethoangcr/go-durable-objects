package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/viethoangcr/go-durable-objects/examples/starter"
	"github.com/viethoangcr/go-durable-objects/internal/version"
)

const (
	newUsage    = "usage: godo new <name> [-module <path>]"
	projectMain = "cmd/server/main.go"
)

func printUsage() {
	fmt.Fprint(flag.CommandLine.Output(), `Usage:
  godo [flags]                        serve the bundled examples
  godo new <name> [-module <path>]    create an application from the starter template
  godo dev [flags]                    run ./cmd/server, or the bundled examples, with volatile state

Flags:
`)
	flag.PrintDefaults()
}

// runNew creates a starter application in a directory named after it.
func runNew(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("new", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	module := flags.String("module", "", "Go module path")
	// Accept the flag before or after the name.
	err := flags.Parse(args)
	target := flags.Arg(0)
	if err == nil && target != "" {
		err = flags.Parse(flags.Args()[1:])
	}
	if err != nil || target == "" || flags.NArg() > 0 {
		return errors.New(newUsage)
	}
	dir, err := filepath.Abs(target)
	if err != nil {
		return err
	}
	app := starter.App{Name: filepath.Base(dir), Module: *module}
	if app.Module == "" {
		app.Module = "example.com/" + app.Name
	}
	// Development builds have no published version, so they keep the template's.
	if strings.HasPrefix(version.Version, "v") {
		app.Godo = version.Version
	}
	files, err := starter.Write(dir, app)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Created %s with %d files. Next:\n\n  cd %s\n  go mod tidy\n  go test ./...\n  godo dev    # or: go run ./cmd/server -local\n\nThen read README.md.\n", app.Name, len(files), target)
	return nil
}

// runDev serves volatile actors: the project in the current directory, or the
// bundled examples when there is none.
func runDev(ctx context.Context, args []string) error {
	if _, err := os.Stat(projectMain); err != nil {
		if len(args) > 0 {
			return fmt.Errorf("godo dev takes flags only in a project with %s", projectMain)
		}
		log.Printf("no %s here; serving the bundled examples", projectMain)
		return serve(ctx, true, false)
	}
	tmp, err := os.MkdirTemp("", "godo-dev-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	// Build first: "go run" does not forward SIGTERM to the server.
	binary := filepath.Join(tmp, "server")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/server")
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		return fmt.Errorf("build ./cmd/server: %w", err)
	}
	log.Print("VOLATILE development server: all state lost on exit")
	server := exec.CommandContext(ctx, binary, append([]string{"-local"}, args...)...)
	server.Stdout, server.Stderr = os.Stdout, os.Stderr
	server.Cancel = func() error { return server.Process.Signal(syscall.SIGTERM) }
	server.WaitDelay = time.Minute
	err = server.Run()
	if ctx.Err() != nil && server.ProcessState != nil && server.ProcessState.Success() {
		return nil // stopped on request
	}
	return err
}
