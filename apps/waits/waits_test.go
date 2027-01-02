// Package waits measures how long an app's own writes wait for a SQLite file that a busy worker
// shares, and how long the worker takes for its work.
package waits

import (
	"bufio"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore"
	_ "modernc.org/sqlite"
)

const (
	signals = 200
	pause   = 10 * time.Millisecond // between two writes of the app
)

// busy is how a file is opened. The other processes of a play get the same WAITS_BUSY.
var busy = "?_pragma=busy_timeout(" + cmp.Or(os.Getenv("WAITS_BUSY"), "10000") + ")&_pragma=journal_mode(WAL)"

var (
	join   = workflow.NewSignal[int]("join")
	charge = workflow.Define("charge", func(ctx workflow.Ctx, n int) (int, error) {
		return workflow.Run(ctx, "bank", func(context.Context) (int, error) { return n, nil })
	})
	// sale takes signals, and starts a child for each.
	sale = workflow.Define("sale", func(ctx workflow.Ctx, n int) (int, error) {
		for i := range n {
			_, err := workflow.Select(ctx, "sell", workflow.On(join, func(ctx workflow.Ctx, v int) (bool, error) {
				_, err := workflow.Spawn(ctx, "charge", charge, []int{v}, workflow.Detach())
				return false, err
			}))
			if err != nil {
				return 0, err
			}
			if err := workflow.Progress(ctx, i); err != nil {
				return 0, err
			}
		}
		return n, nil
	}, workflow.Accepts(join))
	small = workflow.Define("small", func(ctx workflow.Ctx, n int) (int, error) { return steps(ctx, n, 3, 0) })
	long  = workflow.Define("long", func(ctx workflow.Ctx, n int) (int, error) { return steps(ctx, n, 10, 5*time.Millisecond) })
)

func steps(ctx workflow.Ctx, n, of int, takes time.Duration) (int, error) {
	for i := range of {
		_, err := workflow.Run(ctx, fmt.Sprint("step-", i), func(context.Context) (int, error) {
			time.Sleep(takes)
			return i, nil
		})
		if err != nil {
			return 0, err
		}
	}
	return n, nil
}

type world struct {
	db  *sql.DB
	eng *engine.Engine
}

func open(ctx context.Context, path, lock string) (*world, error) {
	db, err := sql.Open("sqlite", "file:"+path+busy+lock)
	if err != nil {
		return nil, err
	}
	st, err := sqlstore.Open(db, sqlite.Dialect{})
	if err != nil {
		return nil, err
	}
	if err := st.Migrate(ctx); err != nil {
		return nil, err
	}
	return &world{db: db, eng: engine.New(st.Backend())}, nil
}

// work serves every flow until ctx ends; leave waits for that end.
func (w *world) work(ctx context.Context) (leave func(), err error) {
	wk := w.eng.Worker(engine.Slots(10))
	if err := wk.Register(sale, charge, small, long); err != nil {
		return nil, err
	}
	var g sync.WaitGroup
	g.Go(func() { _ = wk.Start(ctx) })
	return g.Wait, nil
}

func often() time.Duration { return pause }

// seldom is the quiet time of an app that saves now and then.
func seldom() time.Duration { return 1500*time.Millisecond + rand.N(1500*time.Millisecond) }

// write is one write of the app. It returns how long it took, and whether the file was refused.
func write(ctx context.Context, db *sql.DB) (time.Duration, bool, error) {
	began := time.Now()
	_, err := db.ExecContext(ctx, `INSERT INTO seats (buyer) VALUES ('bob')`)
	took := time.Since(began)
	var c interface{ Code() int }
	if errors.As(err, &c) && c.Code()&0xff == 5 {
		return took, true, nil
	}
	return took, false, err
}

// client writes as the app does, and says "W <microseconds> <refused>" for each write. With a run
// it sends that run a signal after each write, as a shop does; else it writes until stop, and
// is quiet for rest() after each.
func client(ctx context.Context, db *sql.DB, eng *engine.Engine, run string, rest func() time.Duration, stop <-chan struct{}, say func(time.Duration, bool)) error {
	if run == "" {
		select {
		case <-stop:
			return nil
		case <-time.After(rest()):
		}
	}
	for i := 0; run == "" || i < signals; i++ {
		took, refused, err := write(ctx, db)
		if err != nil {
			return err
		}
		say(took, refused)
		if run != "" {
			if err := workflow.Send(ctx, eng, workflow.RunRef{Flow: "sale", ID: workflow.RunID(run)}, join, i, workflow.DeliveryID(fmt.Sprint("join-", i))); err != nil {
				return err
			}
			continue
		}
		select {
		case <-stop:
			return nil
		case <-time.After(rest()):
		}
	}
	return nil
}

// TestRole is the other process of a play: a second worker, or the app. It ends when its
// standard input does.
func TestRole(t *testing.T) {
	role, path, lock, run := os.Getenv("WAITS_ROLE"), os.Getenv("WAITS_PATH"), os.Getenv("WAITS_LOCK"), os.Getenv("WAITS_RUN")
	if role == "" {
		t.Skip("only as a process of its own")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w, err := open(ctx, path, lock)
	if err != nil {
		t.Fatal(err)
	}
	defer w.db.Close()
	in := bufio.NewScanner(os.Stdin)
	stop := make(chan struct{})
	if role == "worker" {
		leave, err := w.work(ctx)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Println("READY")
		for in.Scan() {
		}
		cancel()
		leave()
		return
	}
	fmt.Println("READY")
	in.Scan() // go
	go func() {
		for in.Scan() {
		}
		close(stop)
	}()
	err = client(ctx, w.db, w.eng, run, often, stop, func(d time.Duration, no bool) { fmt.Printf("W %d %v\n", d.Microseconds(), no) })
	if err != nil {
		t.Fatal(err)
	}
}

type process struct {
	cmd *exec.Cmd
	in  interface {
		Write([]byte) (int, error)
		Close() error
	}
	out *bufio.Scanner
}

func begin(t *testing.T, role, path, lock, run string) *process {
	c := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRole$")
	c.Env = append(os.Environ(), "WAITS_ROLE="+role, "WAITS_PATH="+path, "WAITS_LOCK="+lock, "WAITS_RUN="+run)
	c.Stderr = os.Stderr
	in, err := c.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	p := &process{c, in, bufio.NewScanner(out)}
	for p.out.Scan() {
		if p.out.Text() == "READY" {
			return p
		}
	}
	t.Fatalf("the %s did not begin", role)
	return nil
}

// play gives a worker a load, lets the app write beside it, and prints one line. app is none,
// same (the worker's own *sql.DB), handle (a second one), crowd (20 writers
// at once on a second one), seldom (one write after each quiet time of 1.5 to 3 s) or process.
func play(t *testing.T, load, app, lock string) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	path := filepath.Join(t.TempDir(), "waits.db")
	w, err := open(ctx, path, lock)
	if err != nil {
		t.Fatal(err)
	}
	defer w.db.Close()
	if _, err := w.db.ExecContext(ctx, `CREATE TABLE seats (id INTEGER PRIMARY KEY, buyer TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	flow, runs := small, 300
	switch load {
	case "signals":
		flow, runs = sale, 1
	case "slots":
		flow, runs = long, 60
	case "nobody":
		runs = 0
	}
	if os.Getenv("WAITS_LONG") != "" { // a mend that acts every few seconds has to act in each play
		switch load {
		case "small", "two":
			runs *= 5
		case "slots":
			runs *= 10
		}
	}
	arg := 0
	if load == "signals" {
		arg = signals
	}
	// Everything waits behind a pause, so the clock begins when all is there.
	for _, f := range []string{"sale", "small", "long"} {
		if err := w.eng.Pause(ctx, backend.PauseTarget{Flow: f}); err != nil {
			t.Fatal(err)
		}
	}
	var hs []workflow.Handle[int]
	for i := range runs {
		n := arg
		if n == 0 {
			n = i
		}
		h, err := flow.Start(ctx, w.eng, n)
		if err != nil {
			t.Fatal(err)
		}
		hs = append(hs, h)
	}
	run := ""
	if load == "signals" {
		run = string(hs[0].Ref().ID)
		if app == "none" {
			for i := range signals {
				if err := workflow.Send(ctx, w.eng, hs[0].Ref(), join, i, workflow.DeliveryID(fmt.Sprint("join-", i))); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if load != "nobody" { // else the writers of the app have the file for themselves
		leave, err := w.work(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer leave()
		defer cancel()
	}
	if load == "two" {
		other := begin(t, "worker", path, lock, "")
		defer func() { other.in.Close(); _ = other.cmd.Wait() }()
	}

	var (
		took    []time.Duration
		refused int
		mu      sync.Mutex
		say     = func(d time.Duration, no bool) {
			mu.Lock()
			defer mu.Unlock()
			took = append(took, d)
			if no {
				refused++
			}
		}
		stop = make(chan struct{})
		over = make(chan error, 1)
		far  *process
	)
	if app == "process" {
		far = begin(t, "app", path, lock, run)
	}
	began := time.Now()
	for _, f := range []string{"sale", "small", "long"} {
		if err := w.eng.Unpause(ctx, backend.PauseTarget{Flow: f}); err != nil {
			t.Fatal(err)
		}
	}
	switch app {
	case "none":
		over <- nil
	case "same":
		go func() { over <- client(ctx, w.db, w.eng, run, often, stop, say) }()
	case "handle", "crowd", "seldom":
		db, err := sql.Open("sqlite", "file:"+path+busy+lock)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		writers, rest := 1, often
		if app == "seldom" {
			rest = seldom
		}
		if app == "crowd" {
			writers = 20
		}
		var all sync.WaitGroup
		errs := make([]error, writers)
		for i := range writers {
			all.Go(func() { errs[i] = client(ctx, db, w.eng, run, rest, stop, say) })
		}
		go func() { all.Wait(); over <- errors.Join(errs...) }()
	case "process":
		if _, err := far.in.Write([]byte("go\n")); err != nil {
			t.Fatal(err)
		}
		go func() {
			for far.out.Scan() {
				var us int64
				var no bool
				if n, _ := fmt.Sscanf(far.out.Text(), "W %d %t", &us, &no); n == 2 {
					say(time.Duration(us)*time.Microsecond, no)
				}
			}
			over <- far.cmd.Wait()
		}()
	}
	for _, h := range hs {
		if _, err := h.Result(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if load == "nobody" {
		time.Sleep(10 * time.Second)
	}
	wall := time.Since(began)
	close(stop)
	if far != nil {
		far.in.Close()
	}
	if err := <-over; err != nil {
		t.Fatal(err)
	}
	all := make([]string, len(took))
	for i, d := range took {
		all[i] = fmt.Sprint(d.Microseconds())
	}
	slices.Sort(took)
	at := func(pct int) int64 {
		if len(took) == 0 {
			return 0
		}
		return took[min(len(took)-1, len(took)*pct/100)].Milliseconds()
	}
	fmt.Printf("WAITS load=%s app=%s lock=%s work_ms=%d writes=%d refused=%d median_ms=%d p99_ms=%d longest_ms=%d all_us=%s\n",
		load, app, strings.TrimPrefix(lock, "&_txlock="), wall.Milliseconds(), len(took), refused, at(50), at(99), at(100), strings.Join(all, ","))
}

func TestWaits(t *testing.T) {
	for _, lock := range []string{"&_txlock=deferred", "&_txlock=immediate"} {
		for _, load := range []string{"signals", "small", "slots", "two", "nobody"} {
			if strings.HasSuffix(lock, "immediate") && (load == "slots" || load == "two") {
				continue
			}
			for _, app := range []string{"none", "same", "handle", "process", "seldom", "crowd"} {
				switch {
				case load == "nobody" && app != "crowd", app == "crowd" && load != "small" && load != "nobody", app == "seldom" && load == "signals":
					continue
				}
				t.Run(load+"/"+app+"/"+lock[9:], func(t *testing.T) { play(t, load, app, lock) })
			}
		}
	}
}
