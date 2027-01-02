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

// The kill test: a reference flow with a call of every kind, under a limit,
// runs in a child process, which kills itself with SIGKILL at one point: before
// or after any write it sends the backend (killPoints), inside an action's work,
// or inside a lease renewal. A fresh process then finishes the run. Each point is
// one case, named by its kind and its number among that kind: before-Put-3.
const (
	envKill      = "WFTEST_ENGINE_KILL"       // the case folder: set in a child process only
	envKillAt    = "WFTEST_ENGINE_KILL_AT"    // the write point to die at; empty: none; countPoints: count them
	envKillWork  = "WFTEST_ENGINE_KILL_WORK"  // the action to die inside, counted from 1
	envKillRenew = "WFTEST_ENGINE_KILL_RENEW" // "before" or "after": die in the first renewal
	envKillRun   = "WFTEST_ENGINE_KILL_RUN"   // the run id
	envKillLoc   = "WFTEST_ENGINE_KILL_LOC"   // the store: a SQLite file or a Postgres prefix
	envKillDB    = "WFTEST_ENGINE_KILL_DB"    // "sqlite" or "postgres"

	countPoints = "count"

	killLease = 1500 * time.Millisecond // crashLease: a dead holder's run is taken over soon
)

// killPoints are the kinds of write points. The reference flow meets each: Put
// saves a running or a done record, Create makes children, Deliver is the end of
// the empty group, Admit wins the slot of a limit, and Claim took runs.
var killPoints = []string{
	"before-Put", "after-Put", "before-Settle", "after-Settle", "before-Create", "after-Create",
	"before-Deliver", "after-Deliver", "before-Admit", "after-Admit", "after-Claim",
}

// The files a case folder holds.
const (
	fileEffects = "effects" // one line per action run: its id
	fileDone    = "done"    // one line per done record the killed process saved (its id)
	filePoints  = "points"  // the write points of a clean run: one line per point, its kind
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
}).LimitBy(1, func(string) string { return "kill-kid" }) // the second waits for the slot of the first, also of a dead one

// killRef is the reference flow: Do, Run, a Go with three branches, Sleep,
// Wait, Call, a Spawn of no children, a Spawn of two, and a Wait for each group.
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
	none, err := workflow.Spawn(ctx, "sp0", killKid, []string{})
	if err != nil {
		return "", err
	}
	empty, err := workflow.Wait(ctx, "w0", none.Done())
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
	kids := strconv.Itoa(len(empty.Children))
	for _, ch := range res.Children {
		kids += ch.Out
	}
	return strings.Join([]string{a, r, gs, w, c, kids}, "|"), nil
}, workflow.Accepts(killGo)).LimitBy(1, func(string) string { return "kill-ref" })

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

// mortal is the backend of a child process: it counts the write points of each
// kind and dies at the case's one.
type mortal struct {
	*sqlstore.Backend
	at    string // a kind and a number: before-Put-3
	mu    sync.Mutex
	n     map[string]int
	renew string
	log   bool // note the done records: the killed process only
}

func (m *mortal) point(kind string) {
	m.mu.Lock()
	m.n[kind]++
	at := pointName(kind, m.n[kind])
	m.mu.Unlock()
	if at == m.at {
		die()
	}
}

func pointName(kind string, n int) string { return kind + "-" + strconv.Itoa(n) }

func (m *mortal) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	m.point("before-Put")
	if err := m.Backend.Put(ctx, run, l, recs...); err != nil {
		return err
	}
	for _, r := range recs {
		if m.log && r.Status == journal.StatusDone {
			appendLine(filepath.Join(killDir, fileDone), r.ID)
		}
	}
	m.point("after-Put")
	return nil
}

func (m *mortal) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	m.point("before-Settle")
	cs, err := m.Backend.Settle(ctx, l, s)
	m.point("after-Settle")
	return cs, err
}

func (m *mortal) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	m.point("before-Create")
	out, err := m.Backend.Create(ctx, runs...)
	m.point("after-Create")
	return out, err
}

func (m *mortal) Deliver(ctx context.Context, run journal.RunID, sig journal.Record) ([]journal.Change, error) {
	m.point("before-Deliver")
	cs, err := m.Backend.Deliver(ctx, run, sig)
	m.point("after-Deliver")
	return cs, err
}

func (m *mortal) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	m.point("before-Admit")
	ok, cs, err := m.Backend.Admit(ctx, a)
	m.point("after-Admit")
	return ok, cs, err
}

// Claim counts only a claim that took runs: an empty poll is not a point
// another run of the case would meet at the same count.
func (m *mortal) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	out, cs, err := m.Backend.Claim(ctx, req)
	if len(out) > 0 {
		m.point("after-Claim")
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
	at := os.Getenv(envKillAt)
	killWork, _ = strconv.ParseInt(os.Getenv(envKillWork), 10, 64)
	m := &mortal{at: at, n: map[string]int{}, renew: os.Getenv(envKillRenew)}
	m.log = at != "" && at != countPoints || killWork > 0 || m.renew != ""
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
	stop := launch(ctx, w)
	out, err := killRef.Attach(eng, workflow.RunRef{Flow: killRef.Name(), ID: workflow.RunID(os.Getenv(envKillRun))}).Result(ctx)
	if err != nil {
		t.Fatal(err)
	}
	appendLine(filepath.Join(killDir, fileResult), out)
	if err := stop(); err != nil { // and no pass is on its way: the counts are whole
		t.Fatal(err)
	}
	if at == countPoints {
		for kind, n := range m.n {
			for range n {
				appendLine(filepath.Join(killDir, filePoints), kind)
			}
		}
	}
}

// killCase is one point of one engine.
type killCase struct {
	name  string
	at    string // the write point, else empty
	kind  string // of the write point
	work  int64
	renew string
}

// TestEngineKill kills the worker process at every write point of the
// reference flow, inside every action and inside a renewal, on SQLite and
// Postgres. After each kill a fresh process finishes the run. Every call the
// killed process saved as done ran once, any other at most twice, and the
// output is the output of a run with no kill. Each kind of write point is there and
// kills at least once. Each kill inside an action or a renewal comes; of the write
// points one in ten may not, since two runs of the flow may differ by a few writes.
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
		clean := runKillCase(t, e, db, killCase{name: "clean", at: countPoints})
		points := map[string]int{}
		for _, kind := range readLines(t, clean.dir, filePoints) {
			points[kind]++
		}
		want := clean.result
		t.Logf("%s: a clean run has the write points %v; output %q", db, points, want)
		var cases []killCase
		for _, kind := range killPoints {
			if points[kind] == 0 {
				t.Errorf("the reference flow has no write point %s", kind)
			}
			for i := 1; i <= points[kind]; i++ {
				at := pointName(kind, i)
				cases = append(cases, killCase{name: at, at: at, kind: kind})
			}
		}
		writes := len(cases)
		for i := range len(killActions) { // each runs once at least, so each count is reached
			cases = append(cases, killCase{name: pointName("work", i+1), work: int64(i + 1)})
		}
		cases = append(cases, killCase{name: "renew-before", renew: "before"}, killCase{name: "renew-after", renew: "after"})
		sem := make(chan struct{}, 4)
		var mu sync.Mutex
		reached, missed := map[string]int{}, []string{}
		t.Run("cases", func(t *testing.T) {
			for _, c := range cases {
				t.Run(c.name, func(t *testing.T) {
					t.Parallel()
					sem <- struct{}{}
					defer func() { <-sem }()
					got := runKillCase(t, e, db, c)
					switch {
					case c.at == "" && !got.killed:
						t.Error("the process was not killed")
					case c.at != "":
						mu.Lock()
						if got.killed {
							reached[c.kind]++
						} else {
							missed = append(missed, c.name)
						}
						mu.Unlock()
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
		t.Logf("%s: kills at write points %v; not reached %v", db, reached, missed)
		for _, kind := range killPoints {
			if reached[kind] == 0 {
				t.Errorf("no process was killed at a write point %s", kind)
			}
		}
		if n := writes - len(missed); n < writes*9/10 {
			t.Errorf("only %d of %d write points were reached", n, writes)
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
	env := func(at string, work int64, renew string) []string {
		return append(os.Environ(), envKill+"="+dir, envKillAt+"="+at, envKillWork+"="+strconv.FormatInt(work, 10),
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
	if c.at == countPoints {
		child(env(countPoints, 0, ""))
	} else {
		res.killed = child(env(c.at, c.work, c.renew))
		if res.killed {
			_ = os.Remove(filepath.Join(dir, fileResult))
		}
		child(env("", 0, ""))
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
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}
