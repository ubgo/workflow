package enginetest_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// The kill test of design 13.3: a reference flow with ten calls of every kind
// runs in a child process, which kills itself with SIGKILL at one point: before
// or after any write it sends the backend (a Put of a running or done record,
// a Settle, a Create, a Deliver, an Admit, a Claim that took runs), inside an
// action's work, or inside a lease renewal. A fresh process then finishes the
// run. Each point is one case.
const (
	envKill      = "WFTEST_ENGINE_KILL"       // the case folder: set in a child process only
	envKillAt    = "WFTEST_ENGINE_KILL_AT"    // the write point to die at; 0: none; -1: count them
	envKillWork  = "WFTEST_ENGINE_KILL_WORK"  // the action to die inside, counted from 1
	envKillRenew = "WFTEST_ENGINE_KILL_RENEW" // "before" or "after": die in the first renewal
	envKillRun   = "WFTEST_ENGINE_KILL_RUN"   // the run id
	envKillLoc   = "WFTEST_ENGINE_KILL_LOC"   // the store: a SQLite file or a Postgres prefix
	envKillDB    = "WFTEST_ENGINE_KILL_DB"    // "sqlite" or "postgres"

	killLease = 1500 * time.Millisecond // crashLease: a dead holder's run is taken over soon
)

// The files a case folder holds.
const (
	fileEffects = "effects" // one line per action run: its id
	fileDone    = "done"    // one line per done record the killed process saved (its id)
	filePoints  = "points"  // the write points of a clean run
	fileWorks   = "works"   // the actions of a clean run
	fileResult  = "result"  // the run's output, written by the process that saw it end
)

var killGo = workflow.NewSignal[string]("go")

// killActions are the ids of the calls that run an action.
var killActions = map[string]bool{"a1": true, "r1": true, "g1": true, "g2": true, "g3": true, "cr": true, "kr-1": true, "kr-2": true}

// killAction is the Do of the reference flow.
type killAction struct{}

func (killAction) Name() string { return "kill-a" }

func (killAction) Run(ctx context.Context, in string) (string, error) {
	return effect("a1", "A"+in)(ctx)
}

var killChild = workflow.Define("kill-child", func(ctx workflow.Ctx, in string) (string, error) {
	return workflow.Run(ctx, "cr", effect("cr", "C"+in))
})

var killKid = workflow.Define("kill-kid", func(ctx workflow.Ctx, in string) (string, error) {
	return workflow.Run(ctx, "kr-"+in, effect("kr-"+in, "k"+in))
})

// killRef is the reference flow: Do, Run, a Go with three branches, Sleep,
// Wait, Call, Spawn and a Wait for the group.
var killRef = workflow.Define("kill-ref", func(ctx workflow.Ctx, in string) (string, error) {
	a, err := workflow.Do(ctx, "a1", killAction{}, in)
	if err != nil {
		return "", err
	}
	r, err := workflow.Run(ctx, "r1", effect("r1", "R"))
	if err != nil {
		return "", err
	}
	var fs []*workflow.Future[string]
	for _, id := range []string{"g1", "g2", "g3"} {
		fs = append(fs, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return workflow.Run(ctx, id, effect(id, id)) }))
	}
	gs := ""
	for _, f := range fs {
		v, err := f.Get(ctx)
		if err != nil {
			return "", err
		}
		gs += v
	}
	if err := workflow.Sleep(ctx, "s1", 50*time.Millisecond); err != nil {
		return "", err
	}
	w, err := workflow.Wait(ctx, "w1", killGo)
	if err != nil {
		return "", err
	}
	c, err := workflow.Call(ctx, "c1", killChild, "c")
	if err != nil {
		return "", err
	}
	g, err := workflow.Spawn(ctx, "sp1", killKid, []string{"1", "2"})
	if err != nil {
		return "", err
	}
	res, err := workflow.Wait(ctx, "w2", g.Done())
	if err != nil {
		return "", err
	}
	kids := ""
	for _, ch := range res.Children {
		kids += ch.Out
	}
	return strings.Join([]string{a, r, gs, w, c, kids}, "|"), nil
}, workflow.Accepts(killGo))

// The child process's own state.
var (
	killDir   string
	killWorks atomic.Int64
	killWork  int64
	killSlow  bool // the renewal case: r1 outlasts a renewal
)

// effect is an action's work: it notes the run outside the database first,
// then dies there when this is the action the case kills inside.
func effect(id, out string) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		if killDir != "" {
			appendLine(filepath.Join(killDir, fileEffects), id)
			if n := killWorks.Add(1); n == killWork {
				die()
			}
			if killSlow && id == "r1" {
				select { // the renewal kills the process first
				case <-time.After(10 * killLease):
				case <-ctx.Done():
				}
			}
		}
		return out, nil
	}
}

func die() { _ = syscall.Kill(os.Getpid(), syscall.SIGKILL); select {} }

var appendMu sync.Mutex

func appendLine(path, line string) {
	appendMu.Lock()
	defer appendMu.Unlock()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	if _, err := f.WriteString(line + "\n"); err != nil {
		panic(err)
	}
}

// mortal is the backend of a child process: it counts the write points and
// dies at the case's one.
type mortal struct {
	*sqlstore.Backend
	at    int64
	n     atomic.Int64
	renew string
	log   bool // note the done records: the killed process only
}

func (m *mortal) point() {
	if n := m.n.Add(1); n == m.at {
		die()
	}
}

func (m *mortal) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	m.point()
	if err := m.Backend.Put(ctx, run, l, recs...); err != nil {
		return err
	}
	for _, r := range recs {
		if m.log && r.Status == journal.StatusDone {
			appendLine(filepath.Join(killDir, fileDone), r.ID)
		}
	}
	m.point()
	return nil
}

func (m *mortal) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	m.point()
	cs, err := m.Backend.Settle(ctx, l, s)
	m.point()
	return cs, err
}

func (m *mortal) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	m.point()
	out, err := m.Backend.Create(ctx, runs...)
	m.point()
	return out, err
}

func (m *mortal) Deliver(ctx context.Context, run journal.RunID, sig journal.Record) ([]journal.Change, error) {
	m.point()
	cs, err := m.Backend.Deliver(ctx, run, sig)
	m.point()
	return cs, err
}

func (m *mortal) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	m.point()
	ok, cs, err := m.Backend.Admit(ctx, a)
	m.point()
	return ok, cs, err
}

// Claim counts only a claim that took runs: an empty poll is not a point
// another run of the case would meet at the same count.
func (m *mortal) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	out, cs, err := m.Backend.Claim(ctx, req)
	if len(out) > 0 {
		m.point()
	}
	return out, cs, err
}

func (m *mortal) Renew(ctx context.Context, run journal.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if m.renew == "before" {
		die()
	}
	cancel, err := m.Backend.Renew(ctx, run, l, d)
	if m.renew == "after" && err == nil {
		die()
	}
	return cancel, err
}

// killStore opens the case's store, in either process.
func killStore(t testing.TB, db, loc string) *sqlstore.Store {
	var (
		s   *sqlstore.Store
		err error
	)
	switch db {
	case "sqlite":
		s, err = enginetest.OpenSQLite(loc)
	case "postgres":
		s, err = enginetest.OpenPostgres(os.Getenv(enginetest.EnvPostgres), loc)
	default:
		err = fmt.Errorf("unknown database %q", db)
	}
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// killedProcess is the child: it runs the worker until the run ends, and
// dies on the way when the case says so.
func killedProcess(t *testing.T) {
	killDir = os.Getenv(envKill)
	at, _ := strconv.ParseInt(os.Getenv(envKillAt), 10, 64)
	killWork, _ = strconv.ParseInt(os.Getenv(envKillWork), 10, 64)
	m := &mortal{at: at, renew: os.Getenv(envKillRenew), log: at > 0 || killWork > 0 || os.Getenv(envKillRenew) != ""}
	killSlow = m.renew != ""
	s := killStore(t, os.Getenv(envKillDB), os.Getenv(envKillLoc))
	defer s.DB().Close()
	m.Backend = s.Backend()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	eng := engine.New(m, engine.Poll(20*time.Millisecond), engine.Lease(killLease))
	w := eng.Worker()
	if err := w.Register(killRef, killChild, killKid); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	wctx, stop := context.WithCancel(ctx)
	go func() { errc <- w.Start(wctx) }()
	out, err := killRef.Attach(eng, workflow.RunRef{Flow: killRef.Name(), ID: workflow.RunID(os.Getenv(envKillRun))}).Result(ctx)
	if err != nil {
		t.Fatal(err)
	}
	appendLine(filepath.Join(killDir, fileResult), out)
	if at < 0 {
		appendLine(filepath.Join(killDir, filePoints), strconv.FormatInt(m.n.Load(), 10))
		appendLine(filepath.Join(killDir, fileWorks), strconv.FormatInt(killWorks.Load(), 10))
	}
	stop()
	if err := <-errc; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// killCase is one point of one engine.
type killCase struct {
	name     string
	at, work int64
	renew    string
}

// TestEngineKill kills the worker process at every write point of the
// reference flow, inside every action and inside a renewal, on SQLite and
// Postgres. After each kill a fresh process finishes the run. Every call the
// killed process saved as done ran once, any other at most twice, and the
// output is the output of a run with no kill.
func TestEngineKill(t *testing.T) {
	if os.Getenv(envKill) != "" {
		killedProcess(t)
		return
	}
	if testing.Short() {
		t.Skip("kills processes; not in -short")
	}
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		db := e.Name
		clean := runKillCase(t, e, db, killCase{name: "clean", at: -1})
		points, works := atoi(t, readLines(t, clean.dir, filePoints)[0]), atoi(t, readLines(t, clean.dir, fileWorks)[0])
		want := clean.result
		t.Logf("%s: a clean run has %d write points and %d actions; output %q", db, points, works, want)
		var cases []killCase
		for i := int64(1); i <= points; i++ {
			cases = append(cases, killCase{name: "write-" + strconv.FormatInt(i, 10), at: i})
		}
		for i := int64(1); i <= works; i++ {
			cases = append(cases, killCase{name: "work-" + strconv.FormatInt(i, 10), work: i})
		}
		cases = append(cases, killCase{name: "renew-before", renew: "before"}, killCase{name: "renew-after", renew: "after"})
		sem := make(chan struct{}, 4)
		var reached atomic.Int64
		t.Run("cases", func(t *testing.T) {
			for _, c := range cases {
				t.Run(c.name, func(t *testing.T) {
					t.Parallel()
					sem <- struct{}{}
					defer func() { <-sem }()
					got := runKillCase(t, e, db, c)
					if got.killed {
						reached.Add(1)
					}
					if got.result != want {
						t.Fatalf("output %q, want %q", got.result, want)
					}
					counts := map[string]int{}
					for _, id := range readLines(t, got.dir, fileEffects) {
						counts[id]++
					}
					for _, id := range readLines(t, got.dir, fileDone) {
						if killActions[id] && counts[id] != 1 {
							t.Errorf("%s was saved done by the killed process and ran %d times", id, counts[id])
						}
					}
					for id := range killActions {
						if counts[id] == 0 {
							t.Errorf("%s never ran", id)
						}
					}
					for id, n := range counts {
						if n > 2 {
							t.Errorf("%s ran %d times", id, n)
						}
					}
				})
			}
		})
		if n := reached.Load(); n < int64(len(cases))*9/10 {
			t.Errorf("only %d of %d cases reached their kill point", n, len(cases))
		}
	})
}

type killResult struct {
	dir    string
	result string
	killed bool
}

// runKillCase starts the run, runs the killed process, then a fresh one.
func runKillCase(t *testing.T, e enginetest.Engine, db string, c killCase) killResult {
	dir := t.TempDir()
	loc := e.Loc(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	s := killStore(t, db, loc)
	defer s.DB().Close()
	eng := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Lease(killLease))
	h, err := killRef.Start(ctx, eng, "x", workflow.WithSignal(killGo, "G"))
	if err != nil {
		t.Fatal(err)
	}
	run := h.Ref().ID
	env := func(at, work int64, renew string) []string {
		return append(os.Environ(), envKill+"="+dir, envKillAt+"="+strconv.FormatInt(at, 10), envKillWork+"="+strconv.FormatInt(work, 10),
			envKillRenew+"="+renew, envKillRun+"="+string(run), envKillLoc+"="+loc, envKillDB+"="+db)
	}
	child := func(env []string) (killed bool) {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+regexp.QuoteMeta(strings.Split(t.Name(), "/")[0])+"$", "-test.count=1", "-test.v")
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			if ws, ok := ee.Sys().(syscall.WaitStatus); ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL {
				return true
			}
		}
		if err != nil {
			t.Fatalf("child process: %v\n%s", err, out)
		}
		return false
	}
	res := killResult{dir: dir}
	if c.at < 0 {
		child(env(-1, 0, ""))
	} else {
		res.killed = child(env(c.at, c.work, c.renew))
		if res.killed {
			_ = os.Remove(filepath.Join(dir, fileResult))
		}
		child(env(0, 0, ""))
	}
	lines := readLines(t, dir, fileResult)
	if len(lines) == 0 {
		t.Fatal("no process saw the run end")
	}
	res.result = lines[len(lines)-1]
	return res
}

func readLines(t testing.TB, dir, name string) []string {
	f, err := os.Open(filepath.Join(dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		out = append(out, sc.Text())
	}
	return out
}

func atoi(t testing.TB, s string) int64 {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}
