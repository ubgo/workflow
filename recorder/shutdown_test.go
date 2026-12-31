package recorder

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// deadStore never finishes a write until its ctx ends.
type deadStore struct{ Store }

func (deadStore) PutRun(ctx context.Context, _ RunWrite) error { <-ctx.Done(); return ctx.Err() }

// A dead store holds shutdown for the drain bound once, not once per buffered
// notice, whichever branch of Run's loop takes the first, and what was left is
// dropped, counted and told.
func TestShutdownBoundedOnDeadStore(t *testing.T) {
	const notices = 100
	for range 20 { // the loop picks at random between the ended ctx and the buffer
		var told error
		r, err := New(deadStore{NewMemoryStore()}, WithOnError(func(op WriteOp, err error) {
			if op == OpDrop {
				told = err
			}
		}))
		if err != nil {
			t.Fatal(err)
		}
		r.drain = 20 * time.Millisecond
		for i := range notices {
			r.Observer()(workflow.Observed{Run: workflow.RunID(fmt.Sprintf("r_%d", i)), Status: journal.RunRunning})
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("shutdown still waits on a dead store")
		}
		if st := r.Stats(); st.Failed != 1 || st.Dropped != notices-1 || st.Written != 0 {
			t.Fatalf("stats %+v", st)
		}
		if !errors.Is(told, ErrDropped) {
			t.Fatalf("OnError was told %v", told)
		}
	}
}

// A body that names a key twice is never kept with the value the redactor
// could not see; one that does not is kept byte for byte.
func TestJSONPathsRepeatedKeys(t *testing.T) {
	red, err := JSONPaths("card.n")
	if err != nil {
		t.Fatal(err)
	}
	for body, want := range map[string]string{
		`{"card":{"n":"4242"},"card":{}}`:            `{"card":{}}`,
		`{"card":{"n":"4242","n":"1"}}`:              `{"card":{"n":"[REDACTED]"}}`,
		`[{"a":[{"b":1,"b":2}]}]`:                    `[{"a":[{"b":2}]}]`,
		`{"a": {"b": 1}, "c": [{"b": 1}, {"b": 2}]}`: `{"a": {"b": 1}, "c": [{"b": 1}, {"b": 2}]}`,
		`"text"`:                     `"text"`,
		`{"big": 1e999, "s": "a<b"}`: `{"big": 1e999, "s": "a<b"}`,
	} {
		if got := string(red.Redact(PayloadInfo{}, []byte(body))); got != want {
			t.Errorf("%s: got %s, want %s", body, got, want)
		}
	}
}
