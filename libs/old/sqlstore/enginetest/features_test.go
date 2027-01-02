package enginetest_test

import (
	"context"
	"slices"
	"testing"

	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

type deafListener struct{}

func (deafListener) Listen(context.Context, string, func()) error { return nil }

// TestFeatures: an engine on the store has every feature the
// store's documentation promises, an instant wake only with a listener.
func TestFeatures(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		all := journal.Features{journal.Durable, journal.MultiNode, journal.Schedules, journal.ScheduleZones, journal.TxStart, journal.RunHistory}
		opts := map[bool][]sqlstore.Option{false: nil}
		if e.Name == "postgres" {
			opts[true] = []sqlstore.Option{sqlstore.WithListener(deafListener{})}
		}
		for heard, o := range opts {
			want := slices.Clone(all)
			if heard {
				want = append(want, journal.InstantWake)
			}
			be := e.Open(t, e.Loc(t), o...).Backend()
			if got := engine.New(be).Features(); !slices.Equal(got, want) {
				t.Errorf("with a listener %v: features %s, want %s", heard, got, want)
			}
		}
		sqlstore.Features()[0] = journal.InstantWake // a caller's own list
		if got := sqlstore.Features(); !slices.Equal(got, all) {
			t.Errorf("sqlstore.Features() = %s, want %s", got, all)
		}
	})
}
