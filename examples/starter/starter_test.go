package starter

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestWrite(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "orders")
	names, err := Write(dir, App{Name: "orders", Module: "example.com/team/orders", Godo: "v9.8.7"})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"go.mod", ".dockerignore", "Dockerfile", "compose.yaml", "cmd/server/main.go", "deploy/multi/kustomization.yaml"} {
		if !slices.Contains(names, want) {
			t.Errorf("missing %s in %v", want, names)
		}
	}
	err = filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		for _, left := range []string{templateModule, templateName} {
			if strings.Contains(string(data), left) {
				t.Errorf("%s still contains %s", path, left)
			}
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	mod, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"module example.com/team/orders\n", "require github.com/viethoangcr/go-durable-objects v9.8.7\n"} {
		if !strings.Contains(string(mod), want) {
			t.Errorf("go.mod lacks %q:\n%s", want, mod)
		}
	}
}

func TestWriteKeepsUserFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for name, content := range map[string]string{"notes.txt": "mine", "README.md": "my readme"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	app := App{Name: "orders", Module: "example.com/orders"}
	if _, err := Write(dir, app); err == nil || !strings.Contains(err.Error(), "README.md") {
		t.Fatalf("Write over a file = %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "README.md")); err != nil || string(data) != "my readme" || len(entries) != 2 {
		t.Fatalf("a refused Write changed the directory: %q %v %v", data, entries, err)
	}

	if err := os.Remove(filepath.Join(dir, "README.md")); err != nil {
		t.Fatal(err)
	}
	if _, err := Write(dir, app); err != nil {
		t.Fatalf("Write beside other files = %v", err)
	}
	if _, err := Write(dir, app); err == nil {
		t.Fatal("a second Write succeeded")
	}
}

func TestWriteStaysInsideDirectory(t *testing.T) {
	t.Parallel()
	dir, outside := t.TempDir(), t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dir, "cmd")); err != nil {
		t.Fatal(err)
	}
	if _, err := Write(dir, App{Name: "orders", Module: "example.com/orders"}); err == nil {
		t.Fatal("Write followed a link out of the directory")
	}
	if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
		t.Fatalf("wrote outside: %v %v", entries, err)
	}
}

func TestWriteRejectsInvalidNames(t *testing.T) {
	t.Parallel()
	for _, app := range []App{
		{Name: "", Module: "example.com/a"},
		{Name: "Orders", Module: "example.com/a"},
		{Name: "orders-", Module: "example.com/a"},
		{Name: strings.Repeat("a", 41), Module: "example.com/a"},
		{Name: "orders", Module: ""},
		{Name: "orders", Module: "example.com/a\"\nreplace x"},
	} {
		dir := filepath.Join(t.TempDir(), "new")
		if _, err := Write(dir, app); err == nil {
			t.Errorf("Write(%+v) succeeded", app)
		}
		if _, err := os.Stat(dir); err == nil {
			t.Errorf("Write(%+v) created the directory", app)
		}
	}
}
