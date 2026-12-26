package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/viethoangcr/go-durable-objects/internal/version"
)

const mainArgs = "GODO_TEST_MAIN_ARGS"

// TestMainProcess is the body of the processes started by godoCommand.
func TestMainProcess(t *testing.T) {
	raw := os.Getenv(mainArgs)
	if raw == "" {
		t.Skip("helper process")
	}
	var args []string
	if err := json.Unmarshal([]byte(raw), &args); err != nil {
		t.Fatal(err)
	}
	os.Args = append(os.Args[:1], args...)
	main()
	os.Exit(0)
}

func godoCommand(t *testing.T, dir string, args ...string) *exec.Cmd {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMainProcess$")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), mainArgs+"="+string(raw), "BUCKET_URL=")
	return cmd
}

func TestExistingFlags(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		args []string
		ok   bool
		want string
	}{
		{[]string{"-version"}, true, version.String()},
		{[]string{"-help-config"}, true, "LEASE_TTL_S"},
		{[]string{"-local", "-pod"}, false, "-pod requires durable mode"},
		{nil, false, "BUCKET_URL"}, // durable stays the default
	} {
		out, err := godoCommand(t, t.TempDir(), test.args...).CombinedOutput()
		if (err == nil) != test.ok || !strings.Contains(string(out), test.want) {
			t.Errorf("godo %v = %v\n%s", test.args, err, out)
		}
	}
}

func TestNew(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if out, err := godoCommand(t, dir, "new", "orders", "-module", "example.com/team/orders").CombinedOutput(); err != nil {
		t.Fatalf("godo new = %v\n%s", err, out)
	}
	mod := filepath.Join(dir, "orders", "go.mod")
	created, err := os.ReadFile(mod)
	if err != nil || !bytes.HasPrefix(created, []byte("module example.com/team/orders\n")) {
		t.Fatalf("go.mod = %s, %v", created, err)
	}
	edited := []byte("module mine\n")
	if err := os.WriteFile(mod, edited, 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := godoCommand(t, dir, "new", "orders").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "refusing to overwrite") {
		t.Fatalf("second godo new = %v\n%s", err, out)
	}
	if got, err := os.ReadFile(mod); err != nil || !bytes.Equal(got, edited) {
		t.Fatalf("go.mod changed to %s, %v", got, err)
	}
}

func TestNewArguments(t *testing.T) {
	for _, args := range [][]string{nil, {"a", "b"}, {"-unknown", "a"}, {"a", "-module"}, {"Invalid_Name"}} {
		if err := runNew(args, t.Output()); err == nil {
			t.Errorf("godo new %v succeeded", args)
		}
	}
	defer func(previous string) { version.Version = previous }(version.Version)
	version.Version = "v9.8.7"
	dir := filepath.Join(t.TempDir(), "orders")
	if err := runNew([]string{"-module=example.com/x", dir}, t.Output()); err != nil {
		t.Fatal(err)
	}
	mod, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil || !strings.Contains(string(mod), "go-durable-objects v9.8.7\n") {
		t.Fatalf("a release did not pin its own version: %s %v", mod, err)
	}
}

func TestDevServesExamples(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cmd := godoCommand(t, dir, "dev", "-http", ":0")
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "only in a project") {
		t.Fatalf("godo dev with flags = %v\n%s", err, out)
	}
	// Durable settings are refused rather than ignored.
	cmd = godoCommand(t, dir, "dev")
	cmd.Env = append(cmd.Env, "BUCKET_URL=s3://bucket/prefix")
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "bundled examples") || !strings.Contains(string(out), "BUCKET_URL") {
		t.Fatalf("godo dev with BUCKET_URL = %v\n%s", err, out)
	}
}

func TestDevRunsProject(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for name, content := range map[string]string{
		"go.mod": "module example.com/project\n\ngo 1.27.0\n",
		projectMain: `package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM)
	fmt.Println("args", os.Args[1:])
	<-stop
	fmt.Println("stopped")
}
`,
	} {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := godoCommand(t, dir, "dev", "-http", ":0")
	cmd.Env = append(cmd.Env, "GOFLAGS=")
	cmd.Stderr = t.Output()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var lines []string
	for scanner := bufio.NewScanner(stdout); scanner.Scan(); {
		lines = append(lines, scanner.Text())
		if len(lines) == 1 {
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("godo dev = %v", err)
	}
	if want := []string{"args [-local -http :0]", "stopped"}; !slices.Equal(lines, want) {
		t.Fatalf("project output = %q, want %q", lines, want)
	}
}
