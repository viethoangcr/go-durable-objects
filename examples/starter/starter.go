// Package starter holds the application template that "godo new" writes. The
// template is compiled, linted and tested in place as part of this module.
package starter

import (
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"regexp"
	"strings"
)

const (
	templateModule = "github.com/viethoangcr/go-durable-objects/examples/starter/template"
	templateName   = "starter-app"
)

//go:embed all:template
var files embed.FS

var (
	namePattern   = regexp.MustCompile(`^[a-z]([a-z0-9-]{0,38}[a-z0-9])?$`)
	modulePattern = regexp.MustCompile(`^[A-Za-z0-9._~-]+(/[A-Za-z0-9._~-]+)*$`)
	pinPattern    = regexp.MustCompile(`(github\.com/viethoangcr/go-durable-objects) v\S+`)
)

// App names a generated application.
type App struct {
	// Name labels images, Compose and Kubernetes resources: lowercase letters,
	// digits and dashes, at most 40.
	Name string
	// Module is the Go module path.
	Module string
	// Godo is the library version to require. Empty keeps the template's pin.
	Godo string
}

// Write creates the application in dir, which may already exist, and returns
// its files. It never replaces a file: if any path is taken, it writes nothing.
func Write(dir string, app App) ([]string, error) {
	if !namePattern.MatchString(app.Name) {
		return nil, fmt.Errorf("invalid name %q: use 1 to 40 lowercase letters, digits and dashes, starting with a letter", app.Name)
	}
	if !modulePattern.MatchString(app.Module) {
		return nil, fmt.Errorf("invalid module path %q", app.Module)
	}
	names, contents, err := render(app)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir) // links inside dir cannot redirect writes
	if err != nil {
		return nil, err
	}
	defer root.Close()
	var taken []string
	for _, name := range names {
		if _, err := root.Lstat(name); err == nil {
			taken = append(taken, name)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	if len(taken) > 0 {
		return nil, fmt.Errorf("refusing to overwrite files in %s: %s", dir, strings.Join(taken, ", "))
	}
	for i, name := range names {
		if err := root.MkdirAll(path.Dir(name), 0o755); err != nil {
			return nil, err
		}
		if err := create(root, name, contents[i]); err != nil {
			return nil, err
		}
	}
	return names, nil
}

func render(app App) (names, contents []string, err error) {
	replacer := strings.NewReplacer(templateModule, app.Module, templateName, app.Name)
	template, err := fs.Sub(files, "template")
	if err != nil {
		return nil, nil, err
	}
	err = fs.WalkDir(template, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := fs.ReadFile(template, name)
		if err != nil {
			return err
		}
		content := replacer.Replace(string(data))
		// A real go.mod would make the template a separate module, which
		// go:embed skips.
		name, isModule := strings.CutSuffix(name, ".tmpl")
		if isModule && app.Godo != "" {
			content = pinPattern.ReplaceAllString(content, "$1 "+app.Godo)
		}
		names, contents = append(names, name), append(contents, content)
		return nil
	})
	return names, contents, err
}

func create(root *os.Root, name, content string) error {
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = f.WriteString(content)
	return errors.Join(err, f.Close())
}
