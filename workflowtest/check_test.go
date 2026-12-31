package workflowtest_test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

// The body decides on something outside its calls. Check finds it when the flow
// ends there, and also when it goes on as a new generation.
func TestCheckReadsEveryGeneration(t *testing.T) {
	for _, generations := range []int{1, 2} {
		passes := 0
		self := workflow.Ref[string, string]("f")
		fl := flow(func(ctx workflow.Ctx, in string) (string, error) {
			if in == "second" {
				return send(ctx, "last", in)
			}
			if _, err := send(ctx, "first", in); err != nil {
				return "", err
			}
			passes++
			if _, err := send(ctx, fmt.Sprintf("send-%d", passes), in); err != nil {
				return "", err
			}
			if generations == 2 {
				return "", self.ContinueAsNew(ctx, "second")
			}
			return "", nil
		})
		rec := &tb{}
		_, _ = workflowtest.Check(rec, fl, "in")
		if got := strings.Join(rec.errs, "\n"); !strings.Contains(got, "does not repeat its own calls") {
			t.Errorf("%d generation(s): Check reported %q", generations, got)
		}
	}
}

// Two charges with one identity are reported in an earlier generation too, not
// only in the last one.
func TestCheckEqualRequestsInAnEarlierGeneration(t *testing.T) {
	self := workflow.Ref[string, string]("f")
	fl := flow(func(ctx workflow.Ctx, in string) (string, error) {
		if in == "second" {
			return "", nil
		}
		for range 2 {
			if _, err := send(ctx, "charge", "customer 7, 500"); err != nil {
				return "", err
			}
		}
		return "", self.ContinueAsNew(ctx, "second")
	})
	rec := &tb{}
	_, _ = workflowtest.Check(rec, fl, "in")
	if got := strings.Join(rec.errs, "\n"); !strings.Contains(got, "are equal requests") {
		t.Errorf("Check reported %q", got)
	}
}

// Spawn number 1 is never waited on; number 10 is.
func TestCheckTellsGroupsApart(t *testing.T) {
	kid := workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) {
		if in == "lost" {
			return workflow.Wait(ctx, "w", yes) // still waiting when its parent ends
		}
		return in, nil
	}, workflow.Accepts(yes))
	for _, last := range []int{5, 10} {
		fl := flow(func(ctx workflow.Ctx, _ string) (string, error) {
			for i := range last + 1 {
				in := fmt.Sprint("item ", i)
				if i == 1 {
					in = "lost"
				}
				g, err := workflow.Spawn(ctx, "kids", kid, []string{in})
				if err != nil {
					return "", err
				}
				if i == 1 {
					continue
				}
				if _, err := workflow.Wait(ctx, "w", g.Done()); err != nil {
					return "", err
				}
			}
			return "", nil
		})
		rec := &tb{}
		_, err := workflowtest.Check(rec, fl, "in")
		if got := strings.Join(rec.errs, "\n"); !strings.Contains(got, "add Detach") {
			t.Errorf("up to kids#%d: Check reported %q (%v)", last, got, err)
		}
	}
}

// What an earlier generation hands on, and the children its end cancels, are
// checked as the end of the run is.
func TestCheckTheEndOfAGeneration(t *testing.T) {
	self := workflow.Ref[string, string]("f")
	kid := workflow.Define("kid", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "w", yes) }, workflow.Accepts(yes))
	passes := 0
	for want, fl := range map[string]workflow.Flow[string, string]{
		"outside its calls": flow(func(ctx workflow.Ctx, in string) (string, error) {
			if in != "in" {
				return "", nil
			}
			if _, err := send(ctx, "first", in); err != nil {
				return "", err
			}
			passes++
			return "", self.ContinueAsNew(ctx, fmt.Sprint(passes))
		}),
		"add Detach": flow(func(ctx workflow.Ctx, in string) (string, error) {
			if in != "in" {
				return "", nil
			}
			if _, err := workflow.Spawn(ctx, "kids", kid, []string{"a"}); err != nil {
				return "", err
			}
			return "", self.ContinueAsNew(ctx, "second")
		}),
	} {
		rec, dir := &tb{}, t.TempDir()
		_, _ = workflowtest.Check(rec, fl, "in", workflowtest.SaveHistory(dir))
		if got := strings.Join(rec.errs, "\n"); !strings.Contains(got, want) {
			t.Errorf("Check reported %q, want %q", got, want)
		}
		if hs, err := workflowtest.LoadHistories(dir); err != nil || len(hs) != 0 {
			t.Errorf("a fault in one generation, and %d are saved (%v)", len(hs), err)
		}
	}
	dir := t.TempDir()
	good := flow(func(ctx workflow.Ctx, in string) (string, error) {
		if in != "in" {
			return send(ctx, "last", in)
		}
		return "", self.ContinueAsNew(ctx, "second")
	})
	if _, err := workflowtest.Check(t, good, "in", workflowtest.SaveHistory(dir)); err != nil {
		t.Fatal(err)
	}
	hs, err := workflowtest.LoadHistories(dir)
	if err != nil || len(hs) != 2 {
		t.Fatalf("%d histories saved of two generations (%v)", len(hs), err)
	}
	workflowtest.ReplayDir(t, dir, []workflow.Definition{good})
}

// A flow starts two groups and waits for neither. The children of one have ended when the flow
// ends, or its generation does, and that of the other is cancelled: Check names the other alone.
func TestCheckNamesTheSpawnThatLostAChild(t *testing.T) {
	self := workflow.Ref[string, string]("f")
	quick := workflow.Define("quick", func(ctx workflow.Ctx, in string) (string, error) { return send(ctx, "a", in) })
	waits := workflow.Define("waits", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "w", yes) }, workflow.Accepts(yes))
	for name, order := range map[string][]string{"it is the last": {"ended", "lost"}, "it is the first": {"lost", "ended"}} {
		for _, goesOn := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, goes on %v", name, goesOn), func(t *testing.T) {
				rec := &tb{}
				_, err := workflowtest.Check(rec, flow(func(ctx workflow.Ctx, in string) (string, error) {
					if in != "in" {
						return "", nil
					}
					for _, id := range order {
						kid := quick
						if id == "lost" {
							kid = waits
						}
						if _, err := workflow.Spawn(ctx, id, kid, []string{"x"}); err != nil {
							return "", err
						}
					}
					if goesOn {
						return "", self.ContinueAsNew(ctx, "second")
					}
					return "", nil
				}), "in")
				if err != nil {
					t.Fatal(err)
				}
				if len(rec.errs) != 1 || !strings.Contains(rec.errs[0], "the children of lost#0,") {
					t.Errorf("Check reported %q; want one fault, of lost#0", rec.errs)
				}
			})
		}
	}
}

// A history of encrypted payloads replays with the host's codec, and is
// reported, not passed, without it.
func TestReplayOfAnEncryptedHistory(t *testing.T) {
	c, err := codec.Encrypted(codec.JSON(), codec.Keys{
		Seal: []codec.Key{{ID: "s", Secret: bytes.Repeat([]byte{1}, 32)}},
		Hash: []codec.Key{{ID: "h", Secret: bytes.Repeat([]byte{2}, 32)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	st := journal.WithCodec(journal.NewMemoryJournal(), c)
	fl := flow(func(ctx workflow.Ctx, in string) (string, error) { return send(ctx, "a", in) })
	if _, err := workflow.RunInline(t.Context(), fl, "in", workflow.Store(st), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	v, err := st.View(t.Context(), "r")
	if err != nil {
		t.Fatal(err)
	}
	other := flow(func(ctx workflow.Ctx, in string) (string, error) { return send(ctx, "a", in+"!") })
	for name, tc := range map[string]struct {
		fl     workflow.Definition
		opts   []workflowtest.ReplayOption
		stands bool
	}{
		"with the codec":    {fl, []workflowtest.ReplayOption{workflowtest.Codec(c)}, true},
		"another input":     {other, []workflowtest.ReplayOption{workflowtest.Codec(c)}, false},
		"without the codec": {fl, nil, false},
	} {
		if d := workflowtest.Replay(t.Context(), []workflow.Definition{tc.fl}, []workflowtest.History{v}, tc.opts...); (len(d) == 0) != tc.stands {
			t.Errorf("%s: %v", name, d)
		}
	}
}
