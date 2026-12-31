package main

import (
	"bytes"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/undo"
)

// The undo of the page takes a SQL store too.
var _ journal.InlineStore = (*sqlstore.Store)(nil)

var id = regexp.MustCompile(`\b[ri]_[0-9a-f]{32}\b`)

// mark is that of a preview, which holds the random ids.
var mark = regexp.MustCompile(`--seen [0-9a-f]{32}`)

// moved is the answer to a command that made a run due. The worker may have it
// already when the answer is written.
var moved = regexp.MustCompile(`(?m)^((?:send|reset|resume): \S+ is) (?:queued|running|waiting|done|failed|changed)$`)

// known gives each random id of a run a fixed one, in the order they appear,
// so that two runs of the program can be compared.
func known(s string) string {
	seen := map[string]string{}
	s = moved.ReplaceAllString(s, "$1 queued")
	s = mark.ReplaceAllString(s, "--seen 7d0c41f2a95e4b1d8a36c5e09f12b7d4")
	return id.ReplaceAllStringFunc(s, func(old string) string {
		if seen[old] == "" {
			seen[old] = old[:2] + fmt.Sprintf("%x", md5.Sum([]byte{byte(len(seen))}))
		}
		return seen[old]
	})
}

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
	if known(got.String()) != want.String() {
		t.Fatalf("got:\n%s\nwant:\n%s", known(got.String()), &want)
	}
}

// Each run that has stopped can be undone, also one that was cancelled. One
// that waits is refused.
func TestUndoAfterCancel(t *testing.T) {
	ctx, d := t.Context(), &did{}
	bank := &Bank{d}
	s := &shop{w: io.Discard, did: &did{}, bank: bank, courier: &Courier{did: d}}
	s.clk = clock.NewFake(monday)
	s.be = memory.New(memory.WithClock(s.clk))
	if err := s.deploy(ctx, orderV1(bank, s.courier)); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.stop(); err != nil {
			t.Error(err)
		}
	}()
	id, err := s.buy(ctx, "order-1", 40)
	if err != nil {
		t.Fatal(err)
	}
	charge, _ := undo.Undoable(bank)
	if _, err := undo.Run(ctx, s.be.Inline(), workflow.RunID(id), []undo.Action{charge}); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("a run that waits: %v", err)
	}
	if err := s.eng.Cancel(ctx, workflow.RunRef{ID: workflow.RunID(id)}); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second changes nothing
		if _, err := undo.Run(ctx, s.be.Inline(), workflow.RunID(id), []undo.Action{charge}); err != nil {
			t.Fatal(err)
		}
	}
	if want := []string{"bank: took 40 EUR for order-1", "bank: gave 40 EUR back for order-1"}; !slices.Equal(d.lines, want) {
		t.Fatalf("%q", d.lines)
	}
}
