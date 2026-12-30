package main

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	_ "modernc.org/sqlite" // registers the driver "sqlite"
)

// snippet:left
// left counts the runs of v0.2 that have not ended, by status.
func left(ctx context.Context, db *sql.DB) (map[string]int, error) {
	rows, err := db.QueryContext(ctx, `SELECT status, count(*) FROM wf_runs
		WHERE status IN ('scheduled', 'pending', 'active', 'failing') GROUP BY status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	runs := map[string]int{}
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return nil, err
		}
		runs[status] = n
	}
	return runs, rows.Err()
}

// snippet:end

// The change-over on one database: the new tables come beside the old ones
// while v0.2 still works, the old worker finishes its run, and v0.3 starts
// with none of it.
func TestChangeOver(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	path := filepath.Join(dir, "shop.db")
	old := oldShop(t, dir, "v02sql")

	old("shop", path) // v0.2 has a refund that waits for the desk
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := sqlstore.Open(db, sqlite.Dialect{})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if runs, err := left(ctx, db); err != nil || runs["active"] != 1 || len(runs) != 1 {
		t.Fatalf("before the drain: %v, %v", runs, err)
	}

	if out := old("drain", path); out != "refund-7: succeeded\n" {
		t.Fatalf("the old worker printed %q", out)
	}
	if runs, err := left(ctx, db); err != nil || len(runs) > 0 {
		t.Fatalf("after the drain: %v, %v", runs, err)
	}

	// v0.3 knows nothing of the old run: its key is free here.
	eng := engine.New(store.Backend(), engine.Log(nil))
	worker := eng.Worker()
	fl := workflow.Define("refund", func(workflow.Ctx, string) (string, error) { return "paid again", nil })
	if err := worker.Register(fl); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.WithoutCancel(ctx)) }()
	run, err := fl.Start(ctx, eng, "7", workflow.Key("refund-7"))
	if err != nil {
		t.Fatal(err)
	}
	limit, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if out, err := run.Result(limit); err != nil || out != "paid again" {
		t.Errorf("%q, %v", out, err)
	}
	if err := errors.Join(worker.Drain(ctx), <-ended); err != nil {
		t.Error(err)
	}
	var kept int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM wf_runs WHERE status = 'succeeded'`).Scan(&kept); err != nil || kept != 1 {
		t.Errorf("%d old runs, %v", kept, err)
	}
}

// oldShop builds a program of testdata on the v0.2 library and returns a call
// of it.
func oldShop(t *testing.T, dir, program string) func(args ...string) string {
	t.Helper()
	work, err := filepath.Abs("../../legacy/go.work")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(work); err != nil {
		t.Skip("the v0.2 library is not in this tree")
	}
	src, err := filepath.Abs("testdata/" + program + "/main.go")
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, program)
	build := exec.Command("go", "build", "-o", bin, src)
	build.Dir = filepath.Join(filepath.Dir(work), "examples") // the module that has a SQLite driver
	build.Env = append(os.Environ(), "GOWORK="+work)
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	return func(args ...string) string {
		t.Helper()
		out, err := exec.Command(bin, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %v: %s", args, err, out)
		}
		return string(out)
	}
}
