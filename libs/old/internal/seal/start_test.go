package seal

import (
	"context"
	"testing"
)

// A start mark gives its origin once, and only to the very start it was made
// for: another flow, key or input, or a second take, is a direct start.
func TestTakeStart(t *testing.T) {
	lib := Library(true)
	mark := func() context.Context { return WithStart(context.Background(), lib, "f", "k", []byte(`{"a":1}`)) }
	for name, take := range map[string]func(context.Context) Origin{
		"another flow":  func(ctx context.Context) Origin { return TakeStart(ctx, "g", "k", []byte(`{"a":1}`)) },
		"another key":   func(ctx context.Context) Origin { return TakeStart(ctx, "f", "j", []byte(`{"a":1}`)) },
		"another input": func(ctx context.Context) Origin { return TakeStart(ctx, "f", "k", []byte(`{"a":2}`)) },
		"no mark":       func(context.Context) Origin { return TakeStart(context.Background(), "f", "k", []byte(`{"a":1}`)) },
	} {
		if o := take(mark()); o.FromLibrary() {
			t.Errorf("%s: took the library origin", name)
		}
	}
	ctx := mark()
	if o := TakeStart(ctx, "f", "k", []byte(`{"a":1}`)); !o.FromLibrary() || !o.Dry() {
		t.Fatalf("the start the mark was made for got %+v", o)
	}
	if o := TakeStart(ctx, "f", "k", []byte(`{"a":1}`)); o.FromLibrary() {
		t.Fatalf("a second take got the library origin")
	}
}

// The id for a run goes to one start: the next one made with the same ctx, by
// an interceptor or a hook, makes a run of its own.
func TestTakeRun(t *testing.T) {
	ctx := WithRun(context.Background(), "r_1")
	if a, b := TakeRun(ctx), TakeRun(ctx); a != "r_1" || b != "" {
		t.Errorf("took %q, then %q; want the id once", a, b)
	}
	if id := TakeRun(context.Background()); id != "" {
		t.Errorf("a ctx without an id gave %q", id)
	}
}
