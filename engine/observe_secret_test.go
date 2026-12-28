package engine_test

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// An Observer sees errors only in their saved form. Under a sealing codec a
// decoder's failure quotes the payload; the save leaves that text out, and so
// must every notice an Observer gets, since an Observer may send it on (an
// error reporter).
func TestObserverSeesNoPayloadText(t *testing.T) {
	const secret = "12 May 1980"
	key := func(id string, b byte) codec.Key {
		return codec.Key{ID: id, Secret: []byte(strings.Repeat(string(b), 32))}
	}
	c, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: []codec.Key{key("s1", 1)}, Hash: []codec.Key{key("h1", 9)}})
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var seen []journal.Observed
	obs := func(o journal.Observed) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, o)
	}
	r := newRig(t, engine.Codec(c), engine.Observe(obs))
	type was struct{ Born string }
	type now struct{ Born time.Time }
	started := workflow.Define("sec", func(ctx workflow.Ctx, in was) (int, error) { return 1, nil })
	runs := workflow.Define("sec", func(ctx workflow.Ctx, in now) (int, error) { return 1, nil })
	r.worker(r.eng, []workflow.Definition{runs})
	h, err := started.Start(r.ctx, r.engine(engine.Codec(c)), was{Born: secret}) // an engine that has not registered runs
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the run to stop", func() bool {
		s := r.status(h.Ref())
		return s == journal.RunChanged || s == journal.RunFailed
	})
	r.idle(r.eng)
	mu.Lock()
	defer mu.Unlock()
	withErr := 0
	for _, o := range seen {
		if o.Err != nil {
			withErr++
			if o.Status == journal.RunChanged && !errors.Is(o.Err, workflow.ErrChanged) {
				t.Errorf("the saved form lost its code: %v", o.Err)
			}
			if strings.Contains(o.Err.Error(), secret) {
				t.Errorf("an Observer got the payload in a %s notice: %v", o.Status, o.Err)
			}
		}
		b, _ := json.Marshal(o.Record)
		if strings.Contains(string(b), secret) {
			t.Errorf("an Observer got the payload in a record: %s", b)
		}
	}
	if withErr == 0 {
		t.Fatalf("no notice carried an error: %+v", seen)
	}
}
