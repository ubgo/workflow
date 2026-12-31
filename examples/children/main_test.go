package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

// TestOutput holds the program to output.txt, whose parts the page shows.
func TestOutput(t *testing.T) {
	var got bytes.Buffer
	if err := run(t.Context(), &got); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile("output.txt")
	if err != nil {
		t.Fatal(err)
	}
	var want strings.Builder
	for line := range strings.Lines(string(b)) {
		if !strings.HasPrefix(line, "# snippet:") {
			want.WriteString(line)
		}
	}
	if got.String() != want.String() {
		t.Fatalf("got:\n%s\nwant:\n%s", &got, &want)
	}
}

func library() *Library {
	return &Library{Title: "Summer", Photos: map[string]string{"p1": "beach.jpg", "p2": "boat.jpg"}}
}

func TestCheck(t *testing.T) {
	lib, shop := library(), &Shop{}
	ids := []PhotoID{{"summer", "p1"}, {"summer", "p2"}}
	for _, err := range []error{
		errOf(workflowtest.Check(t, ResizeAlbum(Resize(lib)), Album{ID: "summer", Photos: []string{"p1", "p2", "p3"}})),
		errOf(workflowtest.Check(t, Cover(lib), "summer")),
		errOf(workflowtest.Check(t, Card(Resize(lib)), ids[0])),
		errOf(workflowtest.Check(t, Order(shop, Parcel(shop)), "Undredal", workflowtest.With(workflow.WithErrors(codes)))),
		errOf(workflowtest.Check(t, Preview(Resize(lib)), ids)),
		errOf(workflowtest.Check(t, Poster, ids[0], workflowtest.Answers(Printed, "9"))),
	} {
		if err != nil {
			t.Error(err)
		}
	}
}

func errOf[T any](_ T, err error) error { return err }

// The child is known by its input: a reset with the same input starts the same
// child again, another input makes another one, and a list in another order
// keeps every child.
func TestTheInputNamesTheChild(t *testing.T) {
	var seen []string
	child := workflow.Define("child", func(ctx workflow.Ctx, p PhotoID) (string, error) {
		id := string(workflow.Info(ctx).Ref.ID)
		_, err := workflow.Run(ctx, "work", func(context.Context) (bool, error) { seen = append(seen, p.Photo+"="+id); return true, nil })
		return id, err
	})
	list := []PhotoID{{"a", "1"}, {"a", "2"}}
	parent := workflow.Define("parent", func(ctx workflow.Ctx, _ int) (int, error) {
		now, err := workflow.Run(ctx, "list", func(context.Context) ([]PhotoID, error) { return list, nil })
		if err != nil {
			return 0, err
		}
		g, err := workflow.Spawn(ctx, "each", child, now)
		if err != nil {
			return 0, err
		}
		all, err := workflow.Wait(ctx, "all", g.Done())
		return all.Succeeded, err
	})
	opts := []workflow.InlineOption{workflow.Store(filestore.Dir(t.TempDir())), workflow.RunIDOf("r")}
	if _, err := workflow.RunInline(t.Context(), parent, 0, opts...); err != nil {
		t.Fatal(err)
	}
	list = []PhotoID{{"a", "2"}, {"a", "1"}, {"b", "1"}}
	if _, err := workflow.RunInline(t.Context(), parent, 0, append(opts, workflow.ResetFrom("list#0"))...); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 5 || seen[2] != seen[1] || seen[3] != seen[0] || seen[4] == seen[0] {
		t.Fatalf("%q", seen)
	}
}

// After the Timeout a detached child goes on, and another one is cancelled.
func TestTimeoutOfACall(t *testing.T) {
	for _, detach := range []bool{true, false} {
		opts := []workflow.ChildOption{workflow.Timeout(time.Hour)}
		if detach {
			opts = append(opts, workflow.Detach())
		}
		parent := workflow.Define("parent", func(ctx workflow.Ctx, p PhotoID) (string, error) {
			_, err := workflow.Call(ctx, "print", Print, p, opts...)
			return "", err
		})
		last := map[string]workflow.RunStatus{}
		_, err := workflow.RunInline(t.Context(), parent, PhotoID{}, workflow.Clock(clock.NewFake(time.Unix(0, 0))), workflow.Store(see{journal.NewMemoryJournal(), last}))
		if !errors.Is(err, workflow.ErrTimeout) {
			t.Fatal(err)
		}
		if want := map[bool]workflow.RunStatus{true: "", false: workflow.StatusCancelled}[detach]; last["poster.print"] != want {
			t.Errorf("detach %v: the child ended %q", detach, last["poster.print"])
		}
	}
}

// see notes how the runs of a store are settled when they are cancelled.
type see struct {
	journal.InlineStore
	last map[string]workflow.RunStatus
}

func (s see) Settle(ctx context.Context, l journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	cs, err := s.InlineStore.Settle(ctx, l, set)
	if err != nil {
		return cs, err
	}
	v, err := s.View(ctx, set.Run)
	if v.Status == workflow.StatusCancelled {
		s.last[v.Flow] = v.Status
	}
	return cs, err
}

// A branch does not wait.
func TestABranchDoesNotWait(t *testing.T) {
	fl := workflow.Define("branch", func(ctx workflow.Ctx, _ int) (string, error) {
		return workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return workflow.Wait(ctx, "printed", Printed) }).Get(ctx)
	}, workflow.Accepts(Printed))
	_, err := workflow.RunInline(t.Context(), fl, 0)
	if !errors.Is(err, workflow.ErrMisuse) {
		t.Fatal(err)
	}
	t.Log(err)
}

// Without Detach, a child nobody waited for is cancelled when the parent ends.
func TestAParentThatEndsStopsItsChildren(t *testing.T) {
	for _, detach := range []bool{true, false} {
		var opts []workflow.SpawnOption
		if detach {
			opts = append(opts, workflow.Detach())
		}
		parent := workflow.Define("parent", func(ctx workflow.Ctx, p PhotoID) (string, error) {
			_, err := workflow.Spawn(ctx, "print", Print, []PhotoID{p}, opts...)
			return "", err
		})
		store := journal.NewMemoryJournal()
		last := map[string]workflow.RunStatus{}
		var child workflow.RunID
		watch := workflow.Observe(func(o workflow.Observed) {
			if o.Flow == "poster.print" {
				child = o.Run
			}
		})
		if _, err := workflow.RunInline(t.Context(), parent, PhotoID{}, workflow.Store(see{store, last}), watch); err != nil {
			t.Fatal(err)
		}
		v, err := store.View(t.Context(), child)
		if want := map[bool]workflow.RunStatus{true: workflow.StatusWaiting, false: workflow.StatusCancelled}[detach]; err != nil || v.Status != want {
			t.Errorf("detach %v: the child is %s, %v", detach, v.Status, err)
		}
	}
}
