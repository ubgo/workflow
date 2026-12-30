package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fake is a small repository of two modules: the root, and store, which owns
// a table and imports the root.
type fake struct {
	t   *testing.T
	dir string
}

const (
	shopGo  = "package shop\n\n// Buy buys.\nfunc Buy(n int) error { return nil }\n\n// Sell sells.\nfunc Sell() {}\n"
	storeGo = "package store\n\nimport \"example.com/shop\"\n\n// Save saves.\nfunc Save() error { _ = \"CREATE TABLE x\"; return shop.Buy(1) }\n"
	tables  = "-- store on sqlite, generation 1\n\nCREATE TABLE x (id TEXT);\n"
	table   = "store/testdata/schema/sqlite.sql"
	log030  = "## [0.3.0, every module] - 2027-01-01\n"
)

func newFake(t *testing.T) *fake {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	for _, who := range []string{"AUTHOR", "COMMITTER"} {
		t.Setenv("GIT_"+who+"_NAME", "Acme")
		t.Setenv("GIT_"+who+"_EMAIL", "dev@example.com")
	}
	f := &fake{t, t.TempDir()}
	f.git("init", "-q", "-b", "main")
	f.write("go.mod", "module example.com/shop\n\ngo 1.25.0\n")
	f.write("go.work", "go 1.25.0\n\nuse (\n\t.\n\t./store\n)\n")
	f.write("shop.go", shopGo)
	f.write("internal/hidden/hidden.go", "package hidden\n\n// Old is old.\nfunc Old() {}\n")
	f.write("store/go.mod", "module example.com/shop/store\n\ngo 1.25.0\n\nrequire example.com/shop v0.0.0\n\nreplace example.com/shop => ../\n")
	f.write("store/store.go", storeGo)
	f.write(table, tables)
	f.write("CHANGELOG.md", log030)
	f.commit()
	return f
}

func (f *fake) git(args ...string) {
	f.t.Helper()
	if _, err := command(f.dir, "git", args...); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fake) write(name, body string) {
	f.t.Helper()
	p := filepath.Join(f.dir, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fake) commit() {
	f.t.Helper()
	f.git("add", "-A")
	f.git("commit", "-q", "-m", "x")
}

func (f *fake) tag(tags ...string) {
	f.t.Helper()
	for _, t := range tags {
		f.git("tag", t)
	}
}

// check runs the command and compares how many modules failed, and what it
// said; want "" with a negative n is an error.
func (f *fake) check(what string, n int, want ...string) {
	f.t.Helper()
	var out strings.Builder
	got, err := run(&out, f.dir, []string{what})
	said := out.String()
	if err != nil {
		got, said = -1, said+err.Error()
	}
	if got != n {
		f.t.Errorf("%s: %d failed, want %d:\n%s", what, got, n, said)
	}
	for _, w := range want {
		if !strings.Contains(said, w) {
			f.t.Errorf("%s: no %q in:\n%s", what, w, said)
		}
	}
}

func TestNothingToCompare(t *testing.T) {
	f := newFake(t)
	f.check("api", 0, "nothing to compare")
	f.tag("v0.2.7", "store/v0.2.17", "v0.3.0-rc.1", "other")
	f.write("shop.go", "package shop\n")
	f.write(table, "other")
	f.check("api", 0, "nothing to compare: no tag from v0.3.0 on")
	f.check("schema", 0, "nothing to compare")
	f.check("both", -1, "say api or schema")
}

func TestAPI(t *testing.T) {
	f := newFake(t)
	f.tag("v0.3.0", "store/v0.3.0")
	f.check("api", 0, "the root module: nothing taken away since v0.3.0", "store: nothing taken away since store/v0.3.0")

	f.write("shop.go", shopGo+"\n// Lend lends.\nfunc Lend() {}\n")
	f.write("internal/hidden/hidden.go", "package hidden\n")
	f.write("CHANGELOG.md", "## [Unreleased]\n\n"+log030)
	f.check("api", 0, "the root module: nothing taken away")

	f.write("shop.go", strings.ReplaceAll(shopGo, "Sell", "Vend"))
	f.check("api", 1, "Sell: removed", `write "### Upgrade"`)
	f.write("shop.go", strings.ReplaceAll(shopGo, "n int", "n int64"))
	f.check("api", 1, "Buy: changed from func(int) error to func(int64) error")

	f.write("CHANGELOG.md", "## [Unreleased]\n\n### Upgrade\n\n"+log030)
	f.check("api", 0, "the changelog says so", "Buy: changed")
	f.write("CHANGELOG.md", "## [0.3.1] - x\n\n### Upgrade\n\n"+log030)
	f.check("api", 1, "the changelog calls the next release v0.3.1")
	f.write("CHANGELOG.md", "## [0.4.0] - x\n\n"+log030)
	f.check("api", 1, `write "### Upgrade"`)
	f.write("CHANGELOG.md", "## [0.4.0] - x\n\n### Upgrade\n\n"+log030)
	f.check("api", 0, "the changelog says so")

	// The release is out: the new tag is what counts now.
	f.commit()
	f.tag("v0.4.0")
	f.check("api", 0, "the root module: nothing taken away since v0.4.0", "since store/v0.3.0")
}

// TestAPIOldNoteIsNoNote: the note of a release already out says nothing
// about the next one.
func TestAPIOldNoteIsNoNote(t *testing.T) {
	f := newFake(t)
	f.write("CHANGELOG.md", "## [Unreleased]\n\n## [0.3.0, every module] - x\n\n### Upgrade\n")
	f.commit()
	f.tag("v0.3.0", "store/v0.3.0")
	f.write("shop.go", "package shop\n\n// Buy buys.\nfunc Buy(n int) error { return nil }\n")
	f.check("api", 1, "Sell: removed", `write "### Upgrade"`)
}

func TestAPIModuleGone(t *testing.T) {
	f := newFake(t)
	f.tag("v0.3.0", "store/v0.3.0")
	f.git("rm", "-r", "-q", "store")
	f.write("go.work", "go 1.25.0\n\nuse .\n")
	// Only store: the root module is not blamed for a module below it.
	f.check("api", 1, "store: this breaks users of v0.3.0", "the module is gone")
	f.check("schema", 1, table+": gone")
}

func TestAPIPackageGone(t *testing.T) {
	f := newFake(t)
	f.write("extra/extra.go", "package extra\n")
	f.write("cmd/shop/main.go", "package main\n\nfunc main() {}\n")
	f.commit()
	f.tag("v0.3.0")
	f.git("rm", "-r", "-q", "extra", "cmd", "internal")
	f.check("api", 1, "package example.com/shop/extra: gone")
}

func TestSchema(t *testing.T) {
	f := newFake(t)
	f.tag("v0.3.0", "store/v0.3.0")
	f.check("schema", 0, "store: nothing taken away")

	wider := strings.ReplaceAll(tables, "TEXT", "TEXT, n INT")
	f.write(table, wider)
	f.check("schema", -1, "has generation 1, the tag has 1: raise it")
	f.write(table, strings.ReplaceAll(wider, "generation 1", "generation 2"))
	f.check("schema", 1, table+": changed", `write "### Upgrade"`)
	f.write("CHANGELOG.md", "## [store 0.3.1] - x\n\n### Upgrade\n\n"+log030)
	f.check("schema", 1, "the changelog calls the next release v0.3.1")
	f.write("CHANGELOG.md", "## [store 0.4.0] - x\n\n### Upgrade\n\n"+log030)
	f.check("schema", 0, "the changelog says so")

	f.write(table, tables)
	f.write("store/outbox/testdata/schema/sqlite.sql", tables)
	f.write("CHANGELOG.md", log030)
	f.check("schema", 1, "store/outbox/testdata/schema/sqlite.sql: new")
}

// TestSchemaNotWritten: a package that creates tables and keeps no file of
// them is found before there is a tag to compare with.
func TestSchemaNotWritten(t *testing.T) {
	f := newFake(t)
	f.write("store/audit/audit.go", "package audit\n\nconst ddl = `CREATE TABLE y (id TEXT)`\n")
	f.check("schema", 0) // store has no tag yet: nobody uses it
	f.tag("store/v0.2.17")
	f.check("schema", -1, "store/audit/audit.go creates tables, but store/audit/testdata/schema has no file")
	f.write("store/audit/testdata/schema/sqlite.sql", tables)
	f.check("schema", 0, "nothing to compare")
}

// TestTagsOutsideTheHistory: a branch is compared with what it came from, and
// says which newer tags it passed over.
func TestTagsOutsideTheHistory(t *testing.T) {
	f := newFake(t)
	f.tag("v0.3.0")
	f.git("checkout", "-q", "-b", "next")
	f.write("new.go", "package shop\n\n// New is new.\nfunc New() {}\n")
	f.commit()
	f.tag("v0.3.1")
	f.git("checkout", "-q", "main")
	f.check("api", 0, "note: v0.3.1 is not in the history", "nothing taken away since v0.3.0")
}

// TestShallowClone: a clone without tags must not pass for want of them.
func TestShallowClone(t *testing.T) {
	f := newFake(t)
	f.write("a", "a")
	f.commit()
	clone := filepath.Join(t.TempDir(), "clone")
	f.git("clone", "-q", "--depth", "1", "--no-tags", "file://"+f.dir, clone)
	(&fake{t, clone}).check("api", -1, "this clone is shallow")
}
