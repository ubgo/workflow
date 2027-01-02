package journaltest

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// generation is the input of one: its number, and the signals taken so far.
type generation struct {
	Gen  int
	Seen []int
}

// TestRandomWaits drives random flows of waits, groups and timeouts through
// crashes, resets and signals: each one can be finished, takes no signal twice
// and gives each request one effect. WFTEST_WAITS=10m makes it longer.
func TestRandomWaits(t *testing.T) {
	d := 3 * time.Second
	if s := os.Getenv("WFTEST_WAITS"); s != "" {
		var err error
		if d, err = time.ParseDuration(s); err != nil {
			t.Fatal(err)
		}
	}
	end := time.Now().Add(d)
	h := Harness{New: func(*testing.T) journal.InlineStore { return journal.NewMemoryJournal() }}
	n := 0
	counts := map[string]int{}
	for time.Now().Before(end) && !t.Failed() {
		n++
		seed := rand.Uint64()
		h.run(t, []suiteCase{{fmt.Sprint(seed), func(s *suite) { newWaitStory(s, seed, counts).run() }}})
	}
	t.Log(n, counts)
}

// waitStory is one random flow of waits, and what happens to its run.
type waitStory struct {
	*suite
	r          *rand.Rand
	log        []string
	counts     map[string]int // how often each thing happened, over all stories
	num, other workflow.Signal[int]
	child      workflow.Flow[string, string]
	flow       workflow.Flow[generation, []int]
	steps      []waitStep
	gens       int
	sent       int
	started    bool
}

func newWaitStory(s *suite, seed uint64, counts map[string]int) *waitStory {
	z := &waitStory{suite: s, r: rand.New(rand.NewPCG(seed, 9)), counts: counts, num: workflow.NewSignal[int]("num"), other: workflow.NewSignal[int]("other")}
	kinds := make([]int, 3+z.r.IntN(4))
	for i := range kinds {
		kinds[i] = z.r.IntN(len(waitSteps))
		z.steps = append(z.steps, waitSteps[kinds[i]])
	}
	z.gens = 1 + z.r.IntN(3)
	z.child, z.flow = z.childFlow(), z.waitingFlow()
	z.note("kinds %v gens %d", kinds, z.gens)
	return z
}

func (z *waitStory) note(f string, a ...any) { z.log = append(z.log, fmt.Sprintf(f, a...)) }

func (z *waitStory) die(f string, a ...any) {
	z.Helper()
	z.Fatalf("%s\n  %s", fmt.Sprintf(f, a...), strings.Join(z.log, "\n  "))
}

// childFlow has two effects, and by its input a wait or a sleep between them.
func (z *waitStory) childFlow() workflow.Flow[string, string] {
	return workflow.Define("slow", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "c", z.keyed("c"), in); err != nil {
			return "", err
		}
		if strings.HasSuffix(in, "1") {
			if _, err := workflow.Wait(ctx, "w", z.num, workflow.Timeout(30*time.Minute)); err != nil && !errors.Is(err, workflow.ErrTimeout) {
				return "", err
			}
		}
		if strings.HasSuffix(in, "2") {
			if err := workflow.Sleep(ctx, "z", 3*time.Hour); err != nil {
				return "", err
			}
		}
		return do(ctx, "e", z.keyed("e"), in)
	}, workflow.Accepts(z.num))
}

// waitingFlow makes the story's steps in each of its generations, and returns
// the signals it took.
func (z *waitStory) waitingFlow() workflow.Flow[generation, []int] {
	self := workflow.Ref[generation, []int]("waits")
	return workflow.Define("waits", func(ctx workflow.Ctx, x generation) ([]int, error) {
		for i, step := range z.steps {
			if err := step(z, ctx, &x, i); err != nil {
				return nil, err
			}
		}
		if x.Gen++; x.Gen < z.gens {
			return nil, self.ContinueAsNew(ctx, x)
		}
		return x.Seen, nil
	}, workflow.Accepts(z.num, z.other))
}

// waitStep makes the calls of step i of a generation.
type waitStep func(z *waitStory, ctx workflow.Ctx, x *generation, i int) error

var waitSteps = []waitStep{
	(*waitStory).selectSignal,
	(*waitStory).waitSinceReached,
	(*waitStory).spawnReportingEach,
	(*waitStory).spawnCounted,
	(*waitStory).callWithTimeout,
	(*waitStory).doOnce,
	(*waitStory).doInBranches,
}

// stepID is the id of a call of step i.
func stepID(call string, i int) string { return fmt.Sprint(call, i) }

// item is an input no other step of the run gives.
func item(x *generation, i, j int) string { return fmt.Sprint("g", x.Gen, "i", i, "-", j) }

func takeNumber(_ workflow.Ctx, v int) (int, error) { return v, nil }

func (z *waitStory) selectSignal(ctx workflow.Ctx, x *generation, i int) error {
	v, err := workflow.Select(ctx, stepID("sel", i),
		workflow.On(z.num, takeNumber),
		workflow.On(z.other, takeNumber),
		workflow.OnTimeout(time.Hour, func(workflow.Ctx) (int, error) { return -1, nil }))
	if err == nil && v >= 0 {
		x.Seen = append(x.Seen, v)
	}
	return err
}

func (z *waitStory) waitSinceReached(ctx workflow.Ctx, x *generation, i int) error {
	v, err := workflow.Wait(ctx, stepID("since", i), z.num, workflow.SinceReached(), workflow.Timeout(time.Hour))
	if errors.Is(err, workflow.ErrTimeout) {
		return nil
	}
	if err == nil {
		x.Seen = append(x.Seen, v)
	}
	return err
}

func (z *waitStory) spawnReportingEach(ctx workflow.Ctx, x *generation, i int) error {
	g, err := workflow.Spawn(ctx, stepID("each", i), z.child, []string{item(x, i, 0), item(x, i, 1), item(x, i, 2), item(x, i, 0)}, workflow.ReportEach())
	if err != nil {
		return err
	}
	for range 2 {
		if _, err := workflow.Wait(ctx, stepID("ended", i), g.Ended()); err != nil {
			return err
		}
	}
	if i%2 != 0 {
		return nil
	}
	d, err := workflow.Wait(ctx, stepID("done", i), g.Done(), workflow.Timeout(2*time.Hour))
	if errors.Is(err, workflow.ErrTimeout) {
		return nil
	}
	if err == nil && len(d.Children) != 4 {
		return fmt.Errorf("a Done of %d", len(d.Children))
	}
	return err
}

func (z *waitStory) spawnCounted(ctx workflow.Ctx, x *generation, i int) error {
	g, err := workflow.Spawn(ctx, stepID("cnt", i), z.child, []string{item(x, i, 0), item(x, i, 1)}, workflow.CountsOnly(), workflow.Detach())
	if err != nil || i%2 != 0 {
		return err
	}
	_, err = workflow.Select(ctx, stepID("cs", i),
		workflow.On(z.other, takeNumber),
		workflow.On(g.Done(), func(workflow.Ctx, workflow.GroupResult[string]) (int, error) { return 0, nil }))
	return err
}

func (z *waitStory) callWithTimeout(ctx workflow.Ctx, x *generation, i int) error {
	_, err := workflow.Call(ctx, stepID("call", i), z.child, item(x, i, i%3), workflow.Timeout(time.Hour))
	if err != nil && (errors.Is(err, workflow.ErrTimeout) || strings.Contains(err.Error(), "cancel")) {
		return nil
	}
	return err
}

func (z *waitStory) doOnce(ctx workflow.Ctx, x *generation, i int) error {
	_, err := do(ctx, stepID("do", i), z.keyed("p"), item(x, i, 9), attempts(2))
	return err
}

func (z *waitStory) doInBranches(ctx workflow.Ctx, x *generation, i int) error {
	a := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
		return do(ctx, stepID("ba", i), z.keyed("p"), item(x, i, 7), attempts(3))
	})
	b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
		return do(ctx, stepID("bb", i), z.keyed("p"), item(x, i, 8))
	})
	_, _ = b.Get(ctx)
	_, err := a.Get(ctx)
	return err
}

// run tells the story: what happens to the run, then its end, then what it did.
func (z *waitStory) run() {
	for range 5 + z.r.IntN(12) {
		z.act()
	}
	z.finish()
	z.checkEffects()
}

// act is one thing that happens to the run, or to one below it.
func (z *waitStory) act() {
	switch z.r.IntN(8) {
	case 0, 1:
		if z.started {
			z.signal("r")
		}
	case 2:
		z.drive(1+z.r.IntN(20), false)
	case 3, 4:
		z.drive(0, false)
	case 5:
		z.clock.Advance(time.Duration(z.r.IntN(90)) * time.Minute)
		z.note("advance")
	case 6:
		z.resetAnywhere("r", false)
	case 7:
		below := z.below("r")
		if len(below) == 0 {
			return
		}
		kid := below[z.r.IntN(len(below))]
		if z.r.IntN(2) == 0 {
			z.signal(kid)
		} else {
			z.resetAnywhere(kid, true)
		}
	}
}

// signal sends the next number to a run that may have ended.
func (z *waitStory) signal(to string) {
	name := []string{"num", "other"}[z.r.IntN(2)]
	if to != "r" {
		name = "num"
	}
	z.sent++
	err := z.send(to, name, fmt.Sprint(z.sent), fmt.Sprint("d", z.sent))
	if err != nil && !errors.Is(err, workflow.ErrRunEnded) && !errors.Is(err, workflow.ErrNotFound) {
		z.die("send %v", err)
	}
}

func (z *waitStory) tryView(id string) (journal.View, bool) {
	v, err := z.store.View(context.Background(), journal.RunID(id))
	return v, err == nil
}

// drive runs a pass. With writes the process dies after that many; with move the
// clock goes on by itself.
func (z *waitStory) drive(writes int, move bool) {
	st := z.store
	if writes > 0 {
		st = &doomed{InlineStore: z.store, left: writes}
	}
	clk := z.still()
	if move {
		clk = workflow.Clock(z.clock)
	}
	if z.r.IntN(4) == 0 && !move {
		z.world.failNext("p", errBoom)
	}
	ctx, stop := context.WithCancel(context.Background())
	if !move { // a backoff is never over under a still clock
		ctx, stop = context.WithTimeout(ctx, 60*time.Millisecond)
	}
	defer stop()
	out, err := workflow.RunInline(ctx, z.flow, generation{}, workflow.Store(st), workflow.RunIDOf("r"), clk, workflow.Grace(2*time.Second))
	z.note("drive %d: %v %v", writes, out, err)
	z.started = true
	z.checkEnd(out, err, !move && ctx.Err() != nil)
}

// checkEnd holds a pass to its answer. With cut its ctx was over, so the run may
// have ended any way.
func (z *waitStory) checkEnd(out []int, err error, cut bool) {
	var re *workflow.RunError
	switch {
	case err == nil:
		z.counts["done"]++
		sorted := slices.Clone(out)
		slices.Sort(sorted)
		if len(slices.Compact(sorted)) != len(out) {
			z.die("a signal taken twice: %v", out)
		}
	case errors.As(err, &re):
		z.counts[string(re.Status)]++
		if !cut && (re.Status == workflow.StatusChanged || errors.Is(err, workflow.ErrMisuse) || re.Status == workflow.StatusCancelled) {
			z.die("%v", err)
		}
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errDied) || errors.Is(err, journal.ErrLeaseLost):
		z.counts["crash"]++
		z.reopen()
	default:
		z.die("driving: %v", err)
	}
}

// resetAnywhere resets a run from one of its records. A child may refuse it.
func (z *waitStory) resetAnywhere(id string, child bool) {
	v, ok := z.tryView(id)
	if !ok || len(v.Records) == 0 || v.Status == journal.RunRunning {
		return
	}
	rec := v.Records[z.r.IntN(len(v.Records))]
	if rec.Kind == journal.KindSignal {
		return
	}
	req := journal.ResetRequest{From: rec.Key, DropSignals: z.r.IntN(3) == 0, KeepDone: z.r.IntN(2) == 0}
	err := z.reset(id, req)
	z.note("reset %s %+v (%s): %v", id, req, v.Status, err)
	if err != nil && !(child && errors.Is(err, journal.ErrMisuse)) && !errors.Is(err, journal.ErrRunEnded) {
		z.die("reset")
	}
	z.counts["reset"]++
}

// below are the runs a run started, and those they did.
func (z *waitStory) below(id string) (out []string) {
	if v, ok := z.tryView(id); ok {
		for _, c := range v.Children {
			out = append(append(out, string(c.Run)), z.below(string(c.Run))...)
		}
	}
	return out
}

// finish drives the run to its end, with nothing failing any more: it can always
// be finished.
func (z *waitStory) finish() {
	z.world.mu.Lock()
	z.world.fail = map[string][]error{}
	z.world.mu.Unlock()
	for i := range 60 {
		v, ok := z.tryView("r")
		if ok && v.Status == journal.RunDone {
			return
		}
		if i == 59 {
			z.die("cannot be finished: %s %v %+v", v.Status, v.Err, v.Waits)
		}
		if ok && v.Status == journal.RunFailed {
			if err := z.reset("r", journal.ResetRequest{From: v.Anchor}); err != nil {
				z.die("recover: %v", err)
			}
		}
		if i > 1 {
			z.signal("r")
		}
		z.drive(0, true)
	}
}

// checkEffects holds each request to one effect.
func (z *waitStory) checkEffects() {
	z.world.mu.Lock()
	defer z.world.mu.Unlock()
	seen := map[string]int{}
	for _, e := range z.world.effects {
		seen[e]++
		allowed := 1
		if strings.HasSuffix(e, "-0") {
			allowed = 2 // two equal items
		}
		if seen[e] > allowed {
			z.die("%s has %d effects", e, seen[e])
		}
	}
}

// A skip of a case that FlowSuite does not have is told, and one of a case it has
// is not.
func TestUnknownSkips(t *testing.T) {
	known := flowGroups()[0].cases[0].name
	got := unknownSkips(map[string]string{known: "a reason", "renamed since": "a reason", "a case": "a reason"})
	if want := []string{"a case", "renamed since"}; !slices.Equal(got, want) {
		t.Errorf("unknown: %q, want %q", got, want)
	}
}
