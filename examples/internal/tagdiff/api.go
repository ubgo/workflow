package main

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// apidiff is the program that knows which change of a Go API breaks a caller.
// It is run, not imported, so the examples module needs nothing for it, and
// it is fetched only when there is a tag to compare with.
const apidiff = "golang.org/x/exp/cmd/apidiff@v0.0.0-20261121134650-e1094eeca1b5"

// apiBreaks compares the exported API of m's packages with that of its last
// tag. Packages under internal/ are nobody's to use.
func apiBreaks(r *repo, m module) ([]string, error) {
	base, err := r.tree(m)
	if err != nil {
		return nil, err
	}
	now := filepath.Join(r.dir, m.dir)
	if _, err := os.Stat(filepath.Join(now, "go.mod")); errors.Is(err, os.ErrNotExist) {
		return []string{"the module is gone"}, nil
	}
	if r.differ == "" {
		if err := r.installDiffer(); err != nil {
			return nil, err
		}
	}
	was := filepath.Join(base, m.dir)
	then, err := packages(was)
	if err != nil {
		return nil, err
	}
	have, err := packages(now)
	if err != nil {
		return nil, err
	}
	var broke []string
	for _, p := range then {
		if !slices.Contains(have, p) {
			broke = append(broke, "package "+p+": gone")
			continue
		}
		diff, err := r.diff(was, now, p)
		if err != nil {
			return nil, err
		}
		for line := range strings.Lines(diff) {
			if line = strings.TrimSpace(line); line != "" {
				broke = append(broke, p+" "+line)
			}
		}
	}
	return broke, nil
}

// diff is what apidiff says broke in package p between the module at was and
// the one at now. One package at a time: asked for a whole module it takes
// "<path>/...", which in a workspace has the modules below it too.
func (r *repo) diff(was, now, p string) (string, error) {
	old, cur := filepath.Join(r.tmp, "old"), filepath.Join(r.tmp, "new")
	if _, err := command(was, r.differ, "-w", old, p); err != nil {
		return "", err
	}
	if _, err := command(now, r.differ, "-w", cur, p); err != nil {
		return "", err
	}
	return command(r.dir, r.differ, "-incompatible", old, cur)
}

// packages is the import path of every package of the module at dir that
// another module can import.
func packages(dir string) ([]string, error) {
	out, err := command(dir, "go", "list", "-f", `{{if ne .Name "main"}}{{.ImportPath}}{{end}}`, "./...")
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(strings.Fields(out), func(p string) bool {
		return slices.Contains(strings.Split(p, "/"), "internal")
	}), nil
}

func (r *repo) installDiffer() error {
	cmd := filepath.Join(r.tmp, "bin")
	if _, err := command(r.tmp, "env", "GOBIN="+cmd, "go", "install", apidiff); err != nil {
		return err
	}
	r.differ = filepath.Join(cmd, "apidiff")
	return nil
}
