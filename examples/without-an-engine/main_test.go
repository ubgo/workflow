package main

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/filestore"
)

// TestOutput holds the program to output.txt, whose parts the page shows.
func TestOutput(t *testing.T) {
	var got bytes.Buffer
	if err := run(t.Context(), &got); err != nil {
		t.Fatal(err, "\n", &got)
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

// TestWakeOpensWhatIsSealed: the same tool wakes a run whose input is encrypted, and leaves alone
// what is of another flow.
func TestWakeOpensWhatIsSealed(t *testing.T) {
	key := func(id, letter string) []codec.Key {
		return []codec.Key{{ID: id, Secret: []byte(strings.Repeat(letter, 32))}}
	}
	sealed, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: key("s1", "s"), Hash: key("h1", "h")})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	day := clock.NewFake(time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC))
	tl := tool{out: &out, store: filestore.Dir(t.TempDir()), codec: sealed, flow: Remind(Mail{&out}), clk: calendar{day}}
	if err := tl.start(t.Context(), Trial{Name: "alice"}); err != nil {
		t.Fatal(err)
	}
	v, err := tl.store.View(t.Context(), "trial-alice")
	if err != nil || bytes.Contains(v.StartInput, []byte("alice")) {
		t.Fatalf("the input is readable in the folder, or not there: %v", err)
	}
	other := workflow.Define("other", func(ctx workflow.Ctx, n int) (int, error) { return n, workflow.Sleep(ctx, "day", 24*time.Hour) })
	_, err = workflow.RunInline(t.Context(), other, 1, workflow.Store(tl.store), workflow.RunIDOf("other-1"), workflow.Clock(tl.clk))
	if !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	day.Advance(8 * 24 * time.Hour)
	if err := tl.wake(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "alice, do you like it?") {
		t.Fatalf("nobody asked alice:\n%s", &out)
	}
	if v, err := tl.store.View(t.Context(), "other-1"); err != nil || v.Status != workflow.StatusWaiting {
		t.Fatalf("the run of another flow is %s, %v", v.Status, err)
	}
}
