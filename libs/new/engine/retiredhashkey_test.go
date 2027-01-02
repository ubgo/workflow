package engine_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// hashedWith is a codec that encrypts, with one seal key and the hash keys ids, the first in use.
func hashedWith(t *testing.T, ids ...string) engine.Option {
	t.Helper()
	keys := codec.Keys{Seal: []codec.Key{{ID: "s1", Secret: bytes.Repeat([]byte{7}, 32)}}}
	for _, id := range ids {
		keys.Hash = append(keys.Hash, codec.Key{ID: id, Secret: bytes.Repeat([]byte(id[len(id)-1:]), 32)})
	}
	c, err := codec.Encrypted(codec.JSON(), keys)
	if err != nil {
		t.Fatal(err)
	}
	return engine.Codec(c)
}

// hashed fails the test when the input of a run is hashed with another key than the run
// row names: Lacked and the docs tell an operator of the row's key alone.
func (r *rig) hashed(when string, id workflow.RunID, key string) backend.RunRow {
	r.t.Helper()
	row, err := r.be.Get(r.ctx, workflow.RunRef{ID: id})
	if err != nil {
		r.t.Fatalf("%s: %v", when, err)
	}
	if want := "hmac-sha256/" + key; row.KeyHash != want || !strings.HasPrefix(row.InputFP, want+":") {
		r.t.Errorf("%s: the run has the key hash %q and the fingerprint %q, want both under %s", when, row.KeyHash, row.InputFP, key)
	}
	return row
}

// A run that ended and gave its key up has no say in the next run of that key, which is
// hashed with the key in use. A hash key that was retired could never be dropped else,
// for a run key that an app uses again and again.
func TestAFreeKeyDoesNotKeepARetiredHashKey(t *testing.T) {
	r := newRig(t)
	for _, c := range []struct {
		keys []string
		want string
	}{{[]string{"h1"}, "h1"}, {[]string{"h2", "h1"}, "h2"}, {[]string{"h2"}, "h2"}} {
		eng := r.engineOn(r.be, hashedWith(t, c.keys...))
		h, err := shFlow.Start(r.ctx, eng, in{ID: "x"}, workflow.Key("customer"))
		if err != nil {
			t.Fatalf("with the keys %v, a start under a key that no run holds: %v", c.keys, err)
		}
		if err := eng.Cancel(r.ctx, h.Ref()); err != nil {
			t.Fatal(err)
		}
		if row := r.hashed(strings.Join(c.keys, ", "), h.Ref().ID, c.want); !row.Status.Ended() || row.KeepKey {
			t.Fatalf("setting: %+v, want a run that ended and gave its key up", row)
		}
	}
}

// A start of a key whose run has its input under the hash key before is answered as on
// any other day: the same input is ErrExists and brings its signal, another one is
// ErrKeyConflict, and a host without the key that it needs to compare says so.
func TestAStartOfAKeyHeldUnderTheHashKeyBefore(t *testing.T) {
	for _, state := range []string{"running", "kept", "pruned"} {
		t.Run(state, func(t *testing.T) {
			r := newFakeRig(t)
			be := &txMemory{Backend: r.be}
			old := r.engineOn(be, hashedWith(t, "h1"))
			first, err := shFlow.Start(r.ctx, old, in{ID: "x"}, workflow.Key("k"), workflow.KeepKey())
			if err != nil {
				t.Fatal(err)
			}
			if state != "running" {
				if err := old.Cancel(r.ctx, first.Ref()); err != nil {
					t.Fatal(err)
				}
			}
			if state == "pruned" {
				r.fk.Advance(time.Minute)
				if n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.fk.Now(), N: 10}); n != 1 || err != nil {
					t.Fatalf("setting: pruned %d runs, %v", n, err)
				}
			}
			eng, alone := r.engineOn(be, hashedWith(t, "h2", "h1")), r.engineOn(be, hashedWith(t, "h2"))
			for name, host := range map[string]workflow.Host{"Start": eng, "StartTx": eng.Tx(nopTxFor(t))} {
				same, err := shFlow.Start(r.ctx, host, in{ID: "x"}, workflow.Key("k"))
				if !errors.Is(err, workflow.ErrExists) || errors.Is(err, workflow.ErrKeyConflict) || same.Ref() != first.Ref() {
					t.Errorf("%s with the same input: %v, %v; want ErrExists and %v", name, same.Ref(), err, first.Ref())
				}
				other, err := shFlow.Start(r.ctx, host, in{ID: "other"}, workflow.Key("k"))
				if !errors.Is(err, workflow.ErrKeyConflict) || other.Ref() != first.Ref() {
					t.Errorf("%s with another input: %v, %v; want ErrKeyConflict and %v", name, other.Ref(), err, first.Ref())
				}
			}
			var missing *journal.MissingKeyError
			if _, err := shFlow.Start(r.ctx, alone, in{ID: "x"}, workflow.Key("k")); !errors.As(err, &missing) {
				t.Errorf("a host without the key before: %v, want a MissingKeyError", err)
			}
			want := error(nil)
			if state != "running" {
				want = workflow.ErrRunEnded
			}
			h, err := shFlow.Start(r.ctx, eng, in{ID: "x"}, workflow.Key("k"), workflow.WithSignal(shPaid, "yes", workflow.DeliveryID("evt")))
			if state == "running" && errors.Is(err, workflow.ErrExists) {
				err = nil // it brought the signal, and says that the run was there
			}
			if !errors.Is(err, want) || h.Ref() != first.Ref() {
				t.Errorf("with a signal: %v, %v; want %v and %v", h.Ref(), err, want, first.Ref())
			}
			if state == "running" {
				s, err := r.be.Snapshot(r.ctx, first.Ref().ID)
				if err != nil {
					t.Fatal(err)
				}
				var got int
				for _, rec := range s.Records {
					if rec.DeliveryID == "evt" {
						got++
					}
				}
				if got != 1 {
					t.Errorf("the run keeps the signal %d times, want once", got)
				}
			}
		})
	}
}

// between calls then right before the first create, or right after the first read by a
// key, whichever a start does first.
type between struct {
	*Backend
	then func()
}

func (b *between) once() {
	if then := b.then; then != nil {
		b.then = nil
		then()
	}
}

func (b *between) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	row, err := b.Backend.Get(ctx, ref)
	if ref.ID == "" {
		b.once()
	}
	return row, err
}

func (b *between) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	b.once()
	return b.Backend.Create(ctx, runs...)
}

// While a hash key changes, hosts with the one before in use run beside hosts with the new
// one. Two starts of a key with the same input at the same moment, one on each, are one
// run and one ErrExists, as on two equal hosts, and never ErrKeyConflict, which says that
// the input was another.
func TestTwoStartsOfAKeyWhileTheHashKeyChanges(t *testing.T) {
	r := newRig(t)
	old := r.engineOn(r.be, hashedWith(t, "h1", "h2"))
	var won workflow.RunRef
	be := &between{Backend: r.be, then: func() {
		h, err := shFlow.Start(r.ctx, old, in{ID: "x"}, workflow.Key("k"))
		if err != nil {
			t.Errorf("setting: the start on the other host: %v", err)
		}
		won = h.Ref()
	}}
	h, err := shFlow.Start(r.ctx, r.engineOn(be, hashedWith(t, "h2", "h1")), in{ID: "x"}, workflow.Key("k"))
	if won.ID == "" {
		t.Fatal("setting: the other host made no run in between")
	}
	if !errors.Is(err, workflow.ErrExists) || errors.Is(err, workflow.ErrKeyConflict) || h.Ref() != won {
		t.Errorf("the second start of the same key and input: %v, %v; want %v with ErrExists alone", h.Ref(), err, won)
	}
}

// The run under the hash key before ends after it refused the start and before its input
// is compared. The key is free then: the start is made again, also on a host that has not
// the key to compare, and its run is under the key in use. A key that is taken again each
// time ends the tries.
func TestTheRunUnderTheHashKeyBeforeEndsBetween(t *testing.T) {
	for name, c := range map[string]struct {
		keys  []string
		taken bool // again by the old host, after each refusal
	}{"both keys": {keys: []string{"h2", "h1"}}, "the new key alone": {keys: []string{"h2"}}, "taken each time": {[]string{"h2", "h1"}, true}} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			old := r.engineOn(r.be, hashedWith(t, "h1"))
			start := func(eng *engine.Engine) (workflow.RunRef, error) {
				h, err := shFlow.Start(r.ctx, eng, in{ID: "x"}, workflow.Key("k"))
				return h.Ref(), err
			}
			first, err := start(old)
			if err != nil {
				t.Fatal(err)
			}
			refused := 0
			be := &hooked{Backend: r.be}
			be.create = func(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
				if c.taken && refused > 0 {
					if _, err := start(old); err != nil {
						t.Errorf("setting: the key is taken again: %v", err)
					}
				}
				cs, err := r.be.Create(ctx, runs...)
				if errors.Is(err, journal.ErrKeyConflict) {
					refused++
					row, err := r.be.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key})
					if err != nil {
						t.Errorf("setting: %v", err)
					}
					if _, err := r.be.Cancel(ctx, row.ID); err != nil {
						t.Errorf("setting: %v", err)
					}
				}
				return cs, err
			}
			ref, err := start(r.engineOn(be, hashedWith(t, c.keys...)))
			if c.taken {
				if err == nil || refused != 4 {
					t.Errorf("run %v, %v after %d refusals; want an error after the first and three more", ref, err, refused)
				}
				return
			}
			if err != nil || ref.ID == first.ID || refused != 1 {
				t.Fatalf("run %v, %v after %d refusals; want a new run after one", ref, err, refused)
			}
			r.hashed("the new run", ref.ID, "h2")
		})
	}
}

// The read of the run that refused a start fails, or finds that run pruned. The first is the
// error of the start, which may be made again: ErrKeyConflict would be final, and the input
// was the same. The second is a free key.
func TestTheRunThatRefusedAStartCannotBeRead(t *testing.T) {
	errAway := errors.New("the database is away")
	for name, c := range map[string]struct{ read, want error }{"away": {errAway, errAway}, "pruned": {workflow.ErrNotFound, nil}} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			start := func(eng *engine.Engine) (workflow.RunRef, error) {
				h, err := shFlow.Start(r.ctx, eng, in{ID: "x"}, workflow.Key("k"))
				return h.Ref(), err
			}
			first, err := start(r.engineOn(r.be, hashedWith(t, "h1")))
			if err != nil {
				t.Fatal(err)
			}
			refused := 0
			be := &hooked{Backend: r.be}
			be.create = func(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
				cs, err := r.be.Create(ctx, runs...)
				if errors.Is(err, journal.ErrKeyConflict) {
					refused++
				}
				return cs, err
			}
			be.get = func(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
				if ref.ID != "" || refused != 1 {
					return r.be.Get(ctx, ref)
				}
				if _, err := r.be.Cancel(ctx, first.ID); err != nil {
					t.Errorf("setting: %v", err)
				}
				return backend.RunRow{}, c.read
			}
			ref, err := start(r.engineOn(be, hashedWith(t, "h2", "h1")))
			if !errors.Is(err, c.want) || errors.Is(err, workflow.ErrKeyConflict) || refused != 1 {
				t.Errorf("run %v, %v after %d refusals; want %v after one", ref, err, refused, c.want)
			}
			if c.want == nil {
				r.hashed("the new run", ref.ID, "h2")
			}
		})
	}
}
