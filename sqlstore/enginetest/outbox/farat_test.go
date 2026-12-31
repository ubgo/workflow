package outboxtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// TestAnEntryForAFarTimeDoesNotRunNow: a column of the outbox holds times until April
// 2262. The run of an entry with an At after that waits like that of tomorrow.
func TestAnEntryForAFarTimeDoesNotRunNow(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)})
		if err != nil {
			t.Fatal(err)
		}
		r.write(t, true, ship, order{Test: t.Name(), ID: "tomorrow"}, outbox.At(time.Now().Add(24*time.Hour)))
		r.write(t, true, ship, order{Test: t.Name(), ID: "far"}, outbox.At(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)))
		r.write(t, true, ship, order{Test: t.Name(), ID: "now"})
		if n, err := relay.Flush(r.ctx); err != nil || n != 3 {
			t.Fatalf("setting: %d entries were delivered, %v; want 3", n, err)
		}
		if err := r.eng.Idle(r.ctx); err != nil { // every run that is due has run
			t.Fatal(err)
		}
		for id, want := range map[string]int64{"now": 1, "tomorrow": 0, "far": 0} {
			if n := ran(t.Name() + "/" + id); n != want {
				t.Errorf("the run of the entry %q ran %d times, want %d", id, n, want)
			}
		}
	})
}
