//go:build unix

package journaltest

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
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

const (
	killDir = "WORKFLOWTEST_KILL_DIR" // set in the process that is killed: where its store and its effects are
	killAt  = "WORKFLOWTEST_KILL_AT"  // and at which point it dies; 0: nowhere
	killIn  = "WORKFLOWTEST_KILL_IN"  // or inside which action
)

// KillSuite proves a durable store across real process deaths. A flow with a
// call of every kind runs in a process of its own, which is killed with
// SIGKILL at one point: before or after a write, or inside an action. A fresh
// process then finishes the run. Every point is tried, one run each. No call
// that the store has answered it saved as done may ever run again, the one that was
// running may run twice and always under the same key, and the output is that of a
// run nobody killed.
//
// open opens the store in a folder; every process calls it.
func KillSuite(t *testing.T, open func(dir string) (journal.InlineStore, error)) {
	if dir := os.Getenv(killDir); dir != "" {
		if id := os.Getenv(killIn); id != "" {
			dieInside(t, dir, id, open)
		} else {
			killedProcess(t, dir, open)
		}
		return
	}
	t.Run("then a deploy", func(t *testing.T) { killThenDeploy(t, open) })
	want := killRun(t, 0)
	points := want.points
	if points < 40 {
		t.Fatalf("the flow has %d points to die at, which is too few to mean anything", points)
	}
	slots := make(chan struct{}, 8)
	for at := 1; at <= points; at++ {
		t.Run(fmt.Sprintf("dies at %d", at), func(t *testing.T) {
			t.Parallel()
			slots <- struct{}{}
			defer func() { <-slots }()
			got := killRun(t, at)
			if got.output != want.output {
				t.Fatalf("output %q, want %q", got.output, want.output)
			}
			twice := 0
			for name, keys := range got.effects {
				n := len(want.effects[name])
				if n == 0 {
					t.Errorf("%s ran, and never does in a run nobody killed", name)
				}
				for _, k := range keys {
					if k != keys[0] {
						t.Errorf("%s ran under two keys", name)
					}
				}
				twice += len(keys) - n
			}
			for _, key := range got.again {
				t.Errorf("a call ran again under %s, and the store had answered that it saved it as done", key)
			}
			for name := range want.effects {
				if len(got.effects[name]) == 0 {
					t.Errorf("%s never ran", name)
				}
			}
			if both := len(got.effects["x 7"]) == 2 && len(got.effects["y 7"]) == 2; twice > 1 && (!both || twice > 2) { // x and y run side by side
				t.Errorf("%d calls ran again, and only the ones that were running may: %v", twice, got.effects)
			}
		})
	}
}

// killed is what a run left behind outside its store.
type killed struct {
	output  string
	points  int
	effects map[string][]string // each call that really ran: the keys it ran under
	again   []string            // the keys of the calls that ran after the store had saved them as done
}

// savedAs is what stands for the name of a call in a line that says that the store
// has answered: the call under this key is saved as done.
const savedAs = "~saved"

// killRun runs the flow in processes of their own: one that dies at a point,
// then one that finishes.
func killRun(t *testing.T, at int) killed {
	t.Helper()
	dir := t.TempDir()
	run := func(at int) (string, error) {
		cmd := exec.Command(os.Args[0], "-test.run=^"+regexp.QuoteMeta(strings.Split(t.Name(), "/")[0])+"$", "-test.count=1")
		cmd.Env = append(os.Environ(), killDir+"="+dir, killAt+"="+strconv.Itoa(at))
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	if at > 0 {
		out, err := run(at)
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatalf("the process did not die at point %d: %v\n%s", at, err, out)
		}
	}
	if out, err := run(0); err != nil {
		t.Fatalf("after a death at point %d: %v\n%s", at, err, out)
	}
	res := killed{effects: map[string][]string{}}
	out, err := os.ReadFile(filepath.Join(dir, "output"))
	if err != nil {
		t.Fatal(err)
	}
	res.output = string(out)
	points, err := os.ReadFile(filepath.Join(dir, "points"))
	if err != nil {
		t.Fatal(err)
	}
	if res.points, err = strconv.Atoi(string(points)); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(filepath.Join(dir, "effects"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	saved := map[string]bool{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		name, key, _ := strings.Cut(sc.Text(), "\t")
		if name == savedAs {
			saved[key] = true
			continue
		}
		if saved[key] {
			res.again = append(res.again, key)
		}
		res.effects[name] = append(res.effects[name], key)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return res
}

// reaper kills its own process at a point.
type reaper struct {
	at int64
	n  atomic.Int64
}

func (r *reaper) point() {
	if r.n.Add(1) == r.at {
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {} // the signal is on its way: do nothing more
	}
}

// mortal is a store whose writes are points to die at.
type mortal struct {
	journal.InlineStore
	r         *reaper
	e         *effects  // told of each call that is saved as done
	instances *sync.Map // the instance of each run, by its id
}

func (m mortal) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	m.r.point()
	defer m.r.point()
	err := m.InlineStore.Put(ctx, run, l, recs...)
	if err != nil {
		return err
	}
	instance, _ := m.instances.Load(run)
	for _, r := range recs {
		if r.Status != journal.StatusDone || r.Kind != journal.KindDo && r.Kind != journal.KindRun {
			continue
		}
		key := r.Request
		if r.Kind == journal.KindRun {
			key = fmt.Sprintf("%s/%s~a%d", instance, r.ID, r.Attempt)
		}
		if err := m.e.write(savedAs, key); err != nil {
			return err
		}
	}
	return nil
}

func (m mortal) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	defer m.r.point()
	b, err := m.InlineStore.Begin(ctx, req)
	if err == nil {
		m.instances.Store(req.Run, b.Instance)
	}
	return b, err
}

func (m mortal) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	m.r.point()
	defer m.r.point()
	return m.InlineStore.Settle(ctx, l, s)
}

func (m mortal) Deliver(ctx context.Context, run journal.RunID, sig journal.Record) ([]journal.Change, error) {
	defer m.r.point()
	return m.InlineStore.Deliver(ctx, run, sig)
}

// killedProcess is the process that runs the flow, and may die.
func killedProcess(t *testing.T, dir string, open func(string) (journal.InlineStore, error)) {
	at, err := strconv.ParseInt(os.Getenv(killAt), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	store, err := open(filepath.Join(dir, "store"))
	if err != nil {
		t.Fatal(err)
	}
	r := &reaper{at: at}
	log, err := os.OpenFile(filepath.Join(dir, "effects"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	e := &effects{log: log, r: r}
	out, err := workflow.RunInline(context.Background(), killFlow(e), "7", workflow.Store(mortal{store, r, e, new(sync.Map)}), workflow.RunIDOf("kill"),
		workflow.Clock(clock.NewFake(epoch)), workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"yes"`), nil }))
	if err != nil {
		t.Fatal(err)
	}
	for name, v := range map[string]string{"output": out, "points": strconv.FormatInt(r.n.Load(), 10)} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// effects is the world outside: one line per call that really ran, and one per call
// that the store answered it saved as done, in the order it happened.
type effects struct {
	mu  sync.Mutex
	log *os.File
	r   *reaper
}

func (e *effects) do(ctx context.Context, name string) error {
	key, _ := workflow.CallKey(ctx)
	e.r.point()
	err := e.write(name, key)
	e.r.point()
	return err
}

func (e *effects) write(name, key string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, err := fmt.Fprintf(e.log, "%s\t%s\n", name, key)
	return err
}

type killAction struct {
	e    *effects
	name string
}

func (a killAction) Name() string { return a.name }
func (a killAction) Run(ctx context.Context, in string) (string, error) {
	return a.name + in, a.e.do(ctx, a.name+" "+in)
}

// killFlow makes a call of every kind, in two generations.
func killFlow(e *effects) workflow.Flow[string, string] {
	child := workflow.Define("kill-child", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "a", killAction{e, "child-a"}, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "b", killAction{e, "child-b"}, in)
	})
	self := workflow.Ref[string, string]("kill")
	return workflow.Define("kill", func(ctx workflow.Ctx, in string) (string, error) {
		if workflow.Info(ctx).Generation == 2 {
			return workflow.Do(ctx, "last", killAction{e, "last"}, in)
		}
		if _, err := workflow.Do(ctx, "first", killAction{e, "first"}, in); err != nil {
			return "", err
		}
		if _, err := workflow.Run(ctx, "run", func(ctx context.Context) (int, error) { return 1, e.do(ctx, "run") }); err != nil {
			return "", err
		}
		if err := workflow.Event(ctx, "event", "three branches"); err != nil {
			return "", err
		}
		var branches []*workflow.Future[string]
		for _, b := range []string{"x", "y"} {
			branches = append(branches, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return workflow.Do(ctx, b, killAction{e, b}, in) }))
		}
		for _, b := range branches {
			if _, err := b.Get(ctx); err != nil {
				return "", err
			}
		}
		if err := workflow.Sleep(ctx, "sleep", time.Hour); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "wait", approve); err != nil {
			return "", err
		}
		if _, err := workflow.Call(ctx, "call", child, "c"); err != nil {
			return "", err
		}
		g, err := workflow.Spawn(ctx, "spawn", child, []string{"d", "e"})
		if err != nil {
			return "", err
		}
		r, err := workflow.Wait(ctx, "spawned", g.Done())
		if err != nil {
			return "", err
		}
		return "", self.ContinueAsNew(ctx, fmt.Sprint(in, r.Succeeded, r.Children[1].Out))
	}, workflow.Accepts(approve))
}

// shopFlow charges, books a courier and mails; edit changes it as a deploy
// does. The courier retries once.
func shopFlow(e *effects, edit string) workflow.Flow[string, string] {
	name := func(id string) string {
		if edit == "rename "+id {
			return id + "-2"
		}
		return id
	}
	return workflow.Define("shop", func(ctx workflow.Ctx, in string) (string, error) {
		if edit == "insert before" {
			if _, err := workflow.Do(ctx, "audit", killAction{e, "audit"}, in); err != nil {
				return "", err
			}
		}
		if edit != "remove charge" {
			amount := in
			if edit == "another input" {
				amount += "9"
			}
			if _, err := workflow.Do(ctx, name("charge"), killAction{e, "charge"}, amount); err != nil {
				return "", err
			}
		}
		if _, err := workflow.Do(ctx, name("courier"), killAction{e, "courier"}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 2})); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "ok", approve); err != nil {
			return "", err
		}
		out, err := workflow.Do(ctx, name("mail"), killAction{e, "mail"}, in)
		if err == nil && edit == "append" {
			_, err = workflow.Do(ctx, "audit", killAction{e, "audit"}, in)
		}
		return out, err
	}, workflow.Accepts(approve))
}

// dieInside runs the shop until it is inside an action, and dies there.
func dieInside(t *testing.T, dir, id string, open func(string) (journal.InlineStore, error)) {
	store, err := open(filepath.Join(dir, "store"))
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.OpenFile(filepath.Join(dir, "effects"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	r := &reaper{at: 1 << 40}
	if id == "park" {
		_, err := workflow.RunInline(context.Background(), shopFlow(&effects{log: log, r: r}, ""), "7", workflow.Store(store), workflow.RunIDOf("shop"))
		if !errors.Is(err, workflow.ErrWaiting) {
			t.Fatal(err)
		}
	} else {
		r.at = map[string]int64{"charge": 2, "courier": 4}[id] // each action has a point before and after its effect
		_, _ = workflow.RunInline(context.Background(), shopFlow(&effects{log: log, r: r}, ""), "7", workflow.Store(store), workflow.RunIDOf("shop"))
	}
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	select {}
}

// killThenDeploy kills a process inside a call, or after its run parked, and
// lets changed code continue the run: a finished call never runs again, the
// one that was running does, and a change to what the run already did stops it.
func killThenDeploy(t *testing.T, open func(string) (journal.InlineStore, error)) {
	for _, c := range []struct {
		dies, edit string
		stops      bool
		effects    string // charge, courier, mail, audit
	}{
		{"courier", "", false, "1 2 1 0"},
		{"courier", "rename mail", false, "1 2 1 0"},
		{"courier", "append", false, "1 2 1 1"},
		{"courier", "rename charge", true, "1 1 0 0"},
		{"courier", "rename courier", true, "1 1 0 0"},
		{"courier", "insert before", true, "1 1 0 0"},
		{"courier", "remove charge", true, "1 2 0 0"}, // the courier was in flight, so it runs again before the run stops
		{"courier", "another input", true, "1 1 0 0"},
		{"charge", "", false, "2 1 1 0"},
		{"park", "", false, "1 1 1 0"},
		{"park", "append", false, "1 1 1 1"},
		{"park", "rename courier", true, "1 1 0 0"},
	} {
		t.Run(strings.TrimSpace("dies at "+c.dies+", "+c.edit), func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^"+regexp.QuoteMeta(strings.Split(t.Name(), "/")[0])+"$", "-test.count=1")
			cmd.Env = append(os.Environ(), killDir+"="+dir, killIn+"="+c.dies)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("the process did not die: %v\n%s", err, out)
			}
			store, err := open(filepath.Join(dir, "store"))
			if err != nil {
				t.Fatal(err)
			}
			log, err := os.OpenFile(filepath.Join(dir, "effects"), os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = log.Close() }()
			_, err = workflow.RunInline(context.Background(), shopFlow(&effects{log: log, r: &reaper{}}, c.edit), "7", workflow.Store(store), workflow.RunIDOf("shop"),
				workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"yes"`), nil }))
			if c.stops != errors.Is(err, workflow.ErrChanged) || !c.stops && err != nil {
				t.Fatalf("the new code ended with %v", err)
			}
			b, err := os.ReadFile(filepath.Join(dir, "effects"))
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, name := range []string{"charge", "courier", "mail", "audit"} {
				got = append(got, strconv.Itoa(strings.Count(string(b), name+" ")))
			}
			if strings.Join(got, " ") != c.effects {
				t.Fatalf("effects %v, want %s\n%s", got, c.effects, b)
			}
		})
	}
}
