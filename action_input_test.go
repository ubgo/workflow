package workflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

type sent struct {
	ID    string
	Lines []string
	Tags  map[string]string
}

// fills is an action that works on its input, as many client libraries do: it
// fills in an id, sorts a list and adds to a map.
type fills struct {
	fail int // the first tries fail, after the change
	saw  *[]string
}

func (*fills) Name() string { return "fills" }

func (f *fills) Run(_ context.Context, in *sent) (string, error) {
	b, _ := json.Marshal(in)
	*f.saw = append(*f.saw, string(b))
	in.ID = "x1"
	slices.Sort(in.Lines)
	in.Tags["by"] = "client"
	if f.fail--; f.fail >= 0 {
		return "", errors.New("no answer")
	}
	return "ok", nil
}

func (*fills) CanDryRun() bool { return true }

func (f *fills) DryRun(ctx context.Context, in *sent) (string, error) { return f.Run(ctx, in) }

// The action works on its own copy of the input, on every try: what it changes
// reaches neither the body, which would read something else on the next pass,
// nor the next try.
func TestAnActionGetsItsOwnInput(t *testing.T) {
	const plain = `{"ID":"","Lines":["b","a"],"Tags":{"k":"v"}}`
	for name, c := range map[string]struct {
		fail int
		opts []workflow.InlineOption
	}{
		"one try":     {0, nil},
		"a third try": {2, nil},
		"a rehearsal": {0, []workflow.InlineOption{workflow.DryRun()}},
	} {
		t.Run(name, func(t *testing.T) {
			fail := c.fail
			var saw, body []string
			act := &fills{fail: fail, saw: &saw}
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
				in := &sent{Lines: []string{"b", "a"}, Tags: map[string]string{"k": "v"}}
				if _, err := workflow.Do(ctx, "a", act, in, workflow.Retry(workflow.RetryPolicy{Attempts: 3})); err != nil {
					return "", err
				}
				b, _ := json.Marshal(in)
				body = append(body, string(b))
				err := workflow.Sleep(ctx, "s", time.Hour)
				return in.ID, err
			})
			opts := append(c.opts, workflow.Clock(clock.NewFake(time.Unix(1000, 0))), workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r"))
			out, err := workflow.RunInline(context.Background(), fl, "", opts...)
			if err != nil || out != "" {
				t.Fatalf("%q %v", out, err)
			}
			if len(saw) != fail+1 || len(body) < 2 && c.opts == nil {
				t.Fatalf("%d tries, %d passes over the call", len(saw), len(body))
			}
			for _, s := range append(saw, body...) {
				if s != plain {
					t.Errorf("a try or a pass saw %s", s)
				}
			}
		})
	}
}

// writeOnly encodes and does not decode.
type writeOnly struct{ N int }

func (writeOnly) MarshalJSON() ([]byte, error) { return []byte(`"n"`), nil }

type reads[T any] struct{ ran *int }

func (reads[T]) Name() string                                 { return "reads" }
func (r reads[T]) Run(_ context.Context, _ T) (string, error) { *r.ran++; return "", nil }

// An input the action could never be given stops the run before anything is
// saved or sent.
func TestAnInputThatDoesNotDecode(t *testing.T) {
	ran := 0
	st := journal.NewMemoryJournal()
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "a", reads[writeOnly]{&ran}, writeOnly{1}, workflow.Retry(workflow.RetryPolicy{Attempts: 3}))
	})
	_, err := workflow.RunInline(context.Background(), fl, "", workflow.Store(st), workflow.RunIDOf("r"))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "writeOnly") || ran != 0 {
		t.Fatalf("%v, the action ran %d times", err, ran)
	}
	v, err := st.View(context.Background(), "r")
	if err != nil || len(v.Records) != 0 {
		t.Fatalf("%v, saved %+v", err, v.Records)
	}
}
