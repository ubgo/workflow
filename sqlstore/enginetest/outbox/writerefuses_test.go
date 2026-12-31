package outboxtest

import (
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// TestWriteRefusesWhatCannotStart: a key that no start may have is refused while the
// app's transaction is open, and the transaction goes on. Kept, such an entry would be
// relayed for ever; an empty key dropped in silence would start two runs for one order.
func TestWriteRefusesWhatCannotStart(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		tx, err := r.st.DB().BeginTx(r.ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		in := order{Test: t.Name(), ID: "x"}
		for what, key := range map[string]string{
			"empty": "", "a space": "order 42", "a call's mark": "order#42", "a letter beyond ASCII": "bestellung-ü",
			"the form of a run's id": "r_" + strings.Repeat("0", 32), "too long for any start": strings.Repeat("k", 256),
		} {
			want := workflow.ErrMisuse
			if len(key) > 191 && e.Name == "postgres" { // the table is narrower there, and is asked first
				want = outbox.ErrInvalid
			}
			for _, opts := range [][]outbox.WriteOption{{outbox.Key(key)}, {outbox.Key(key), outbox.KeepKey()}} {
				if id, err := outbox.Write(r.ctx, r.ob, tx, ship, in, opts...); !errors.Is(err, want) || id != "" {
					t.Errorf("a key that is %s: entry %q, %v; want %v", what, id, err, want)
				}
			}
		}
		// What fits a start and not the table is refused before Postgres sees it, or
		// the transaction would be lost.
		long := strings.Repeat("k", 192)
		if _, err := outbox.Write(r.ctx, r.ob, tx, ship, in, outbox.Key(long)); (e.Name == "postgres") != errors.Is(err, outbox.ErrInvalid) || e.Name != "postgres" && err != nil {
			t.Errorf("a key of 192 characters: %v", err)
		}
		for what, opt := range map[string]outbox.WriteOption{
			"a long queue": outbox.Queue(long), "a queue with a zero byte": outbox.Queue("a\x00b"),
			"a long label": outbox.Labels(map[string]string{"url": strings.Repeat("u", 1001)}),
		} {
			if _, err := outbox.Write(r.ctx, r.ob, tx, ship, in, opt); !errors.Is(err, workflow.ErrMisuse) {
				t.Errorf("%s: %v, want ErrMisuse", what, err)
			}
		}
		// Every other option of a start, and the longest key and queue, are taken.
		if _, err := outbox.Write(r.ctx, r.ob, tx, ship, in, outbox.Key("a/B:9@x+y=z._-"), outbox.Priority(-3),
			outbox.Labels(map[string]string{"a team": "ü"}), outbox.Queue(long[:128])); err != nil {
			t.Error(err)
		}
		if _, err := outbox.Write(r.ctx, r.ob, tx, ship, in, outbox.Key(long[1:])); err != nil {
			t.Error(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("a refused Write left the app's transaction unusable: %v", err)
		}
	})
}

// TestWriteRefusesABadID: an entry without a key has its ID for one, so an ID that no
// key may be is refused too.
func TestWriteRefusesABadID(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		opts := []outbox.Option{outbox.WithIDGenerator(func() (string, error) { return "entry 1", nil })}
		if e.Name == "postgres" {
			opts = append(opts, outbox.WithTablePrefix(r.loc))
		}
		ob, err := outbox.New(r.st.DB(), e.Dialect(), opts...)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := r.st.DB().BeginTx(r.ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := outbox.Write(r.ctx, ob, tx, ship, order{Test: t.Name(), ID: "x"}); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("an ID with a space: %v, want ErrMisuse", err)
		}
	})
}
