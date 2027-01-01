package outboxtest

import (
	"errors"
	"strings"
	"testing"
	"time"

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
			for _, opts := range [][]outbox.WriteOption{{outbox.Key(key)}, {outbox.Key(key), outbox.KeepKey()}} {
				if id, err := outbox.Write(r.ctx, r.ob, tx, ship, in, opts...); !errors.Is(err, workflow.ErrMisuse) || id != "" {
					t.Errorf("a key that is %s: entry %q, %v; want ErrMisuse", what, id, err)
				}
			}
		}
		long := strings.Repeat("k", 255)
		for what, opt := range map[string]outbox.WriteOption{
			"a long queue": outbox.Queue(long), "a queue with a zero byte": outbox.Queue("a\x00b"),
			"a long label":               outbox.Labels(map[string]string{"url": strings.Repeat("u", 1001)}),
			"a time after the year 9999": outbox.At(time.Unix(1<<40, 0)),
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
		if _, err := outbox.Write(r.ctx, r.ob, tx, ship, in, outbox.Key(long)); err != nil {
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

// TestWriteRefusesAnIDThatIsNoText: Postgres could not keep it, so SQLite does not either.
func TestWriteRefusesAnIDThatIsNoText(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		for _, id := range []string{"entry\x001", "entry\xff"} {
			opts := []outbox.Option{outbox.WithIDGenerator(func() (string, error) { return id, nil })}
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
			_, err = outbox.Write(r.ctx, ob, tx, ship, order{Test: t.Name(), ID: "x"}, outbox.Key("order-1"))
			_ = tx.Rollback()
			if !errors.Is(err, outbox.ErrInvalid) {
				t.Errorf("the ID %q: %v, want ErrInvalid", id, err)
			}
		}
	})
}
