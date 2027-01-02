package engine_test

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// hashes is a codec that hashes under one key and does not say which it has.
type hashes struct{ journal.Codec }

func (hashes) KeyHashID() string { return "h2" }

func (hashes) KeyHash(_ context.Context, _ string, b []byte) ([]byte, error) { return b, nil }

// keeps is a codec that says which keys it has, and counts how often it is asked.
type keeps struct {
	hashes
	has   func(need string) bool
	asked *atomic.Int32
}

func (k keeps) Holds(need string) bool { k.asked.Add(1); return k.has(need) }

// What a worker answers a claim that asks what it has: the codec by its name, JSON
// always, the key it hashes with, and for any other key what the codec says. The
// codec is asked once for a need in one claim, however often the backend asks. A
// codec that panics has nothing, and the worker goes on.
func TestWhatAWorkerHolds(t *testing.T) {
	needs := []string{"codec:json", "codec:other", "hash:h1", "hash:h2", "seal:s1"} // the codecs below hash with h2
	var asked atomic.Int32
	keep := func(has func(string) bool) journal.Codec { return keeps{hashes{codec.JSON()}, has, &asked} }
	for name, tc := range map[string]struct {
		codec journal.Codec
		has   []string // of needs
		asks  int32    // of KeyHolder.Holds in one claim
		log   string
	}{
		"JSON":                         {codec.JSON(), []string{"codec:json"}, 0, ""},
		"a codec that only hashes":     {hashes{codec.JSON()}, []string{"codec:json", "hash:h2"}, 0, ""},
		"a codec that says its keys":   {keep(func(n string) bool { return n == "hash:h1" || n == "seal:s1" }), []string{"codec:json", "hash:h1", "hash:h2", "seal:s1"}, 3, ""},
		"a codec that forgets its own": {keep(func(string) bool { return false }), []string{"codec:json", "hash:h2"}, 3, ""},
		"a codec that panics":          {keep(func(string) bool { panic("no keys today") }), []string{"codec:json", "hash:h2"}, 3, "no keys today"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			asked.Store(0)
			type answer struct {
				has  map[string]bool
				asks int32
			}
			answers := make(chan answer, 1)
			var once sync.Once
			be := &hooked{Backend: r.be, claim: func(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
				once.Do(func() {
					a := answer{has: map[string]bool{}}
					for range 3 {
						for _, n := range needs {
							if q.Holds(n) {
								a.has[n] = true
							}
						}
					}
					a.asks = asked.Load()
					answers <- a
				})
				return r.be.Claim(ctx, q)
			}}
			eng := r.engineOn(be, engine.Codec(tc.codec))
			fl := tickFlow("held")
			r.worker(eng, defs(fl))
			got := recv(t, answers, "a claim")
			want := map[string]bool{}
			for _, n := range tc.has {
				want[n] = true
			}
			if !maps.Equal(got.has, want) || got.asks != tc.asks {
				t.Errorf("the worker has %v and asked its codec %d times, want %v and %d", got.has, got.asks, want, tc.asks)
			}
			if !strings.Contains(r.log.String(), tc.log) {
				t.Errorf("the log does not say %q:\n%s", tc.log, r.log.String())
			}
			// a run that needs no key runs, whatever the codec says of keys, and so
			// does one under the key the codec hashes with
			ids := []workflow.RunID{"plain"}
			if slices.Contains(tc.has, "hash:h2") {
				ids = append(ids, "keyed")
			}
			for _, id := range ids {
				hash := "sha256"
				if id == "keyed" {
					hash = "hmac-sha256/h2"
				}
				if _, err := r.be.Create(r.ctx, backend.NewRun{ID: id, Flow: "held", Instance: string(id), Input: []byte(`{}`), InputFP: "sha256:x", Codec: "json", KeyHash: hash, Version: 1}); err != nil {
					t.Fatal(err)
				}
				r.eventually("the run "+string(id), func() bool {
					row, err := r.be.Get(r.ctx, workflow.RunRef{ID: id})
					return err == nil && row.Status == journal.RunDone
				})
			}
		})
	}
}

// lateKey is a codec that lacks the key k7 until it gets it.
type lateKey struct {
	journal.Codec
	has   *atomic.Bool
	lacks *atomic.Int32 // how often it could not open a payload
}

func (c lateKey) Holds(need string) bool { return need == "seal:k7" && c.has.Load() }

func (c lateKey) Unmarshal(ctx context.Context, i journal.CodecInfo, b []byte, v any) error {
	if !c.has.Load() {
		c.lacks.Add(1)
		return &journal.MissingKeyError{Need: "seal:k7"}
	}
	return c.Codec.Unmarshal(ctx, i, b, v)
}

// A worker that lacks a key gives the run back once and leaves it. The same worker
// takes it again as soon as its codec has the key.
func TestAWorkerThatGetsAKeyTakesItsRunBack(t *testing.T) {
	r, be := newLooksRig(t)
	var has atomic.Bool
	var lacks atomic.Int32
	eng := r.engineOn(be, engine.Node("n"), engine.Codec(lateKey{codec.JSON(), &has, &lacks}), engine.GiveBackDelay(time.Millisecond))
	fl := tickFlow("late")
	h, err := fl.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	r.worker(eng, defs(fl))
	r.eventually("the run to be given back", func() bool {
		row, err := r.be.Get(r.ctx, h.Ref())
		return err == nil && len(row.NeedsKey) == 1 && row.NeedsKey[0] == "seal:k7"
	})
	if !be.more(r.ctx, 5, "n") {
		t.Fatal("the worker does not claim any more")
	}
	if n := lacks.Load(); n != 1 {
		t.Errorf("a worker without the key took the run %d times, want once", n)
	}
	has.Store(true)
	if got, err := h.Result(r.ctx); err != nil || got.N != 1 {
		t.Errorf("with the key: %v (%v)", got, err)
	}
}

// lineNeed is a lateKey that names its key with the line end of the file it was read from.
type lineNeed struct{ lateKey }

func (c lineNeed) Holds(string) bool { return false }

func (c lineNeed) Unmarshal(ctx context.Context, i journal.CodecInfo, b []byte, v any) error {
	if !c.has.Load() {
		c.lacks.Add(1)
		return &journal.MissingKeyError{Need: "seal:k7\n"}
	}
	return c.Codec.Unmarshal(ctx, i, b, v)
}

// TestANeedOfTwoLinesIsNotKept: no store could look for such a need, so the run is given
// back without it, the log says so, and the worker tries again until the key is there.
func TestANeedOfTwoLinesIsNotKept(t *testing.T) {
	r, be := newLooksRig(t)
	var has atomic.Bool
	var lacks atomic.Int32
	c := lineNeed{lateKey{codec.JSON(), &has, &lacks}}
	eng := r.engineOn(be, engine.Node("n"), engine.Codec(c), engine.GiveBackDelay(time.Millisecond))
	fl := tickFlow("line")
	h, err := fl.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	r.worker(eng, defs(fl))
	r.eventually("the run to be tried again", func() bool { return lacks.Load() > 1 })
	if row, err := r.be.Get(r.ctx, h.Ref()); err != nil || len(row.NeedsKey) != 0 {
		t.Errorf("the run needs %q, %v", row.NeedsKey, err)
	}
	if log := r.log.String(); !strings.Contains(log, "no run can wait for") {
		t.Errorf("the log does not name the need:\n%s", log)
	}
	has.Store(true)
	if got, err := h.Result(r.ctx); err != nil || got.N != 1 {
		t.Errorf("with the key: %v (%v)", got, err)
	}
}
