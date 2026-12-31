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

// fz is the input of a generation: its number, and the signals taken so far.
type fz struct {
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
		h.run(t, []suiteCase{{fmt.Sprint(seed), func(s *suite) { randomWaits(s, seed, counts) }}})
	}
	t.Log(n, counts)
}

func randomWaits(s *suite, seed uint64, counts map[string]int) {
	r := rand.New(rand.NewPCG(seed, 9))
	var log []string
	note := func(f string, a ...any) {
		log = append(log, fmt.Sprintf(f, a...))
	}
	die := func(f string, a ...any) {
		s.Helper()
		s.Fatalf("%s\n  %s", fmt.Sprintf(f, a...), strings.Join(log, "\n  "))
	}
	num, other := workflow.NewSignal[int]("num"), workflow.NewSignal[int]("other")
	slow := workflow.Define("slow", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "c", s.keyed("c"), in); err != nil {
			return "", err
		}
		if strings.HasSuffix(in, "1") {
			if _, err := workflow.Wait(ctx, "w", num, workflow.Timeout(30*time.Minute)); err != nil && !errors.Is(err, workflow.ErrTimeout) {
				return "", err
			}
		}
		if strings.HasSuffix(in, "2") {
			if err := workflow.Sleep(ctx, "z", 3*time.Hour); err != nil {
				return "", err
			}
		}
		return do(ctx, "e", s.keyed("e"), in)
	}, workflow.Accepts(num))
	self := workflow.Ref[fz, []int]("fz")
	kinds := make([]int, 3+r.IntN(4))
	for i := range kinds {
		kinds[i] = r.IntN(7)
	}
	gens := 1 + r.IntN(3)
	fl := workflow.Define("fz", func(ctx workflow.Ctx, x fz) ([]int, error) {
		for i, k := range kinds {
			id := func(p string) string { return fmt.Sprint(p, i) }
			item := func(j int) string { return fmt.Sprint("g", x.Gen, "i", i, "-", j) }
			take := func(_ workflow.Ctx, v int) (int, error) { return v, nil }
			switch k {
			case 0:
				v, err := workflow.Select(ctx, id("sel"), workflow.On(num, take), workflow.On(other, take), workflow.OnTimeout(time.Hour, func(workflow.Ctx) (int, error) { return -1, nil }))
				if err != nil {
					return nil, err
				}
				if v >= 0 {
					x.Seen = append(x.Seen, v)
				}
			case 1:
				v, err := workflow.Wait(ctx, id("since"), num, workflow.SinceReached(), workflow.Timeout(time.Hour))
				if err == nil {
					x.Seen = append(x.Seen, v)
				} else if !errors.Is(err, workflow.ErrTimeout) {
					return nil, err
				}
			case 2:
				g, err := workflow.Spawn(ctx, id("each"), slow, []string{item(0), item(1), item(2), item(0)}, workflow.ReportEach())
				if err != nil {
					return nil, err
				}
				for range 2 {
					if _, err := workflow.Wait(ctx, id("ended"), g.Ended()); err != nil {
						return nil, err
					}
				}
				if i%2 == 0 {
					d, err := workflow.Wait(ctx, id("done"), g.Done(), workflow.Timeout(2*time.Hour))
					if err != nil && !errors.Is(err, workflow.ErrTimeout) {
						return nil, err
					}
					if err == nil && (len(d.Children) != 4) {
						return nil, fmt.Errorf("a Done of %d", len(d.Children))
					}
				}
			case 3:
				g, err := workflow.Spawn(ctx, id("cnt"), slow, []string{item(0), item(1)}, workflow.CountsOnly(), workflow.Detach())
				if err != nil {
					return nil, err
				}
				if i%2 == 0 {
					if _, err := workflow.Select(ctx, id("cs"), workflow.On(other, take), workflow.On(g.Done(), func(workflow.Ctx, workflow.GroupResult[string]) (int, error) { return 0, nil })); err != nil {
						return nil, err
					}
				}
			case 4:
				if _, err := workflow.Call(ctx, id("call"), slow, item(i%3), workflow.Timeout(time.Hour)); err != nil && !errors.Is(err, workflow.ErrTimeout) && !strings.Contains(err.Error(), "cancel") {
					return nil, err
				}
			case 5:
				if _, err := do(ctx, id("do"), s.keyed("p"), item(9), attempts(2)); err != nil {
					return nil, err
				}
			case 6:
				a := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, id("ba"), s.keyed("p"), item(7), attempts(3)) })
				b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, id("bb"), s.keyed("p"), item(8)) })
				_, _ = b.Get(ctx)
				if _, err := a.Get(ctx); err != nil {
					return nil, err
				}
			}
		}
		if x.Gen++; x.Gen < gens {
			return nil, self.ContinueAsNew(ctx, x)
		}
		return x.Seen, nil
	}, workflow.Accepts(num, other))
	sent := 0
	send := func(to string) {
		name := []string{"num", "other"}[r.IntN(2)]
		if to != "r" {
			name = "num"
		}
		sent++
		err := s.send(to, name, fmt.Sprint(sent), fmt.Sprint("d", sent))
		if err != nil && !errors.Is(err, workflow.ErrRunEnded) && !errors.Is(err, workflow.ErrNotFound) {
			die("send %v", err)
		}
	}
	started := false
	view := func(id string) (journal.View, bool) {
		v, err := s.store.View(context.Background(), journal.RunID(id))
		return v, err == nil
	}
	drive := func(writes int, move bool) {
		st := s.store
		if writes > 0 {
			st = &doomed{InlineStore: s.store, left: writes}
		}
		clk := s.still()
		if move {
			clk = workflow.Clock(s.clock)
		}
		if r.IntN(4) == 0 && !move {
			s.world.failNext("p", errBoom)
		}
		ctx, stop := context.WithCancel(context.Background())
		if !move { // a backoff is never over under a still clock
			ctx, stop = context.WithTimeout(ctx, 60*time.Millisecond)
		}
		defer stop()
		out, err := workflow.RunInline(ctx, fl, fz{}, workflow.Store(st), workflow.RunIDOf("r"), clk, workflow.Grace(2*time.Second))
		note("drive %d: %v %v", writes, out, err)
		started = true
		var re *workflow.RunError
		switch {
		case err == nil:
			counts["done"]++
			sorted := slices.Clone(out)
			slices.Sort(sorted)
			if len(slices.Compact(sorted)) != len(out) {
				die("a signal taken twice: %v", out)
			}
		case errors.As(err, &re):
			counts[string(re.Status)]++
			if !move && ctx.Err() != nil {
				break
			}
			if re.Status == workflow.StatusChanged || errors.Is(err, workflow.ErrMisuse) || re.Status == workflow.StatusCancelled {
				die("%v", err)
			}
		case errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errDied) || errors.Is(err, journal.ErrLeaseLost):
			counts["crash"]++
			s.reopen()
		default:
			die("driving: %v", err)
		}
	}
	reset := func(id string, child bool) {
		v, ok := view(id)
		if !ok || len(v.Records) == 0 || v.Status == journal.RunRunning {
			return
		}
		rec := v.Records[r.IntN(len(v.Records))]
		if rec.Kind == journal.KindSignal {
			return
		}
		req := journal.ResetRequest{From: rec.Key, DropSignals: r.IntN(3) == 0, KeepDone: r.IntN(2) == 0}
		err := s.reset(id, req)
		note("reset %s %+v (%s): %v", id, req, v.Status, err)
		if err != nil && !(child && errors.Is(err, journal.ErrMisuse)) && !errors.Is(err, journal.ErrRunEnded) {
			die("reset")
		}
		counts["reset"]++
	}
	family := func() (out []string) {
		var walk func(id string)
		walk = func(id string) {
			if v, ok := view(id); ok {
				for _, c := range v.Children {
					out = append(out, string(c.Run))
					walk(string(c.Run))
				}
			}
		}
		walk("r")
		return out
	}
	note("kinds %v gens %d", kinds, gens)
	for range 5 + r.IntN(12) {
		switch r.IntN(8) {
		case 0, 1:
			if started {
				send("r")
			}
		case 2:
			drive(1+r.IntN(20), false)
		case 3, 4:
			drive(0, false)
		case 5:
			s.clock.Advance(time.Duration(r.IntN(90)) * time.Minute)
			note("advance")
		case 6:
			reset("r", false)
		case 7:
			if f := family(); len(f) > 0 {
				c := f[r.IntN(len(f))]
				if r.IntN(2) == 0 {
					send(c)
				} else {
					reset(c, true)
				}
			}
		}
	}
	s.world.mu.Lock()
	s.world.fail = map[string][]error{}
	s.world.mu.Unlock()
	for i := range 60 {
		v, ok := view("r")
		if ok && v.Status == journal.RunDone {
			break
		}
		if i == 59 {
			die("cannot be finished: %s %v %+v", v.Status, v.Err, v.Waits)
		}
		if ok && v.Status == journal.RunFailed {
			if err := s.reset("r", journal.ResetRequest{From: v.Anchor}); err != nil {
				die("recover: %v", err)
			}
		}
		if i > 1 {
			send("r")
		}
		drive(0, true)
	}
	// one request, one effect
	s.world.mu.Lock()
	defer s.world.mu.Unlock()
	seen := map[string]int{}
	for _, e := range s.world.effects {
		seen[e]++
		allowed := 1
		if strings.HasSuffix(e, "-0") {
			allowed = 2 // two equal items
		}
		if seen[e] > allowed {
			die("%s has %d effects", e, seen[e])
		}
	}
}
