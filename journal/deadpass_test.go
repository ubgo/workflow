package journal

import (
	"context"
	"testing"
	"time"
)

type plainTable struct{ runs map[RunID]*RunState }

func (m plainTable) Update(_ context.Context, fn func(Tx) error) error { return fn(m) }
func (m plainTable) Run(id RunID) (*RunState, error)                   { return m.runs[id], nil }
func (m plainTable) Create(st *RunState) error                         { m.runs[st.Run] = st; return nil }

// A job's try read its key; the next one's process died before anybody knew
// whether it did. A worker that takes the run over notes that nobody knows; an
// operator of an exclusive store (filestore) who resets or cancels it must too.
func TestReviewOperatorOverADeadPassNotesIt(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, way := range []string{"worker", "reset", "cancel"} {
		s := NewStore(plainTable{map[RunID]*RunState{}}, StoreOptions{Exclusive: true})
		begin := func(op bool) Begun {
			b, err := s.Begin(ctx, BeginRequest{Run: "j", Flow: "f", Version: 1, Input: []byte(`{}`), InputFP: "x", Now: now, Operator: op})
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
		b := begin(false)
		if _, err := s.Settle(ctx, b.Lease, Settlement{Run: "j", Status: RunQueued, BodyTries: 1, BodyKeyed: true, Now: now}); err != nil {
			t.Fatal(err)
		}
		begin(false) // and the process dies
		switch way {
		case "worker":
			begin(false)
		case "reset":
			if _, err := s.Reset(ctx, "j", begin(true).Lease, ResetRequest{From: FromBody, Now: now}); err != nil {
				t.Fatal(err)
			}
		case "cancel":
			if _, err := s.Settle(ctx, begin(true).Lease, Settlement{Run: "j", Status: RunCancelled, Now: now}); err != nil {
				t.Fatal(err)
			}
		}
		v, err := s.View(ctx, "j")
		if err != nil {
			t.Fatal(err)
		}
		keyed := v.BodyKeyed
		if way == "reset" {
			keyed = v.Past[len(v.Past)-1].BodyKeyed
		}
		if keyed {
			t.Errorf("%s: the dead try is said to have read its key, so a later no would settle it", way)
		}
	}
}

// The same try of a job that a parent called, whichever way its run ends or
// starts again after the worker died.
func TestADeadPassIsNotedHoweverItsRunGoesOn(t *testing.T) {
	for way, on := range map[string]func(w *world){
		"cancelled once its lease is over": func(w *world) {
			_, err := w.st.Cancel(bg, "k", w.now, true)
			w.no(err)
		},
		"cancelled, then taken over": func(w *world) {
			_, err := w.st.Cancel(bg, "k", w.now, false)
			w.no(err)
			st := w.runs["k"]
			_, err = w.st.Begin(bg, BeginRequest{Run: "k", Flow: st.Flow, Version: 1, InputFP: st.StartFP, Input: st.StartInput, Now: w.now})
			w.no(err)
		},
		"started again by its parent": func(w *world) {
			w.resetParent()
			w.req.LeaseOver = true
			w.create(w.req)
		},
	} {
		t.Run(way, func(t *testing.T) {
			w := newWorld(t, shapes[0])
			w.create(w.req)
			w.settle("k", w.work("k"), Settlement{Status: RunQueued, BodyTries: 1, BodyKeyed: true})
			w.work("k") // and the worker dies
			on(w)
			v, err := w.st.View(bg, "k")
			w.no(err)
			end, keyed := v.BodyEnd, v.BodyKeyed
			if v.Attempt > 1 {
				if v.BodyKeyed {
					t.Error("an attempt that never ran is said to have read its key")
				}
				end, keyed = v.Past[0].BodyEnd, v.Past[0].BodyKeyed
			}
			if end != BodyUnknown || keyed {
				t.Errorf("the dead try: end %q, read its key %v", end, keyed)
			}
		})
	}
}
