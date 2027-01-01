package history_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// kept is a backend that shows one View for every run.
type kept struct {
	*memory.Backend
	view journal.View
}

func (k kept) View(context.Context, workflow.RunID) (journal.View, error) { return k.view, nil }

// create makes one queued run of a version of flow f.
func create(t *testing.T, be backend.Backend, version int, tick time.Time) workflow.RunID {
	t.Helper()
	id := journal.NewRunID()
	_, err := be.Create(t.Context(), backend.NewRun{ID: id, Flow: "f", Instance: journal.NewInstanceID(), Version: version,
		Input: []byte(`{}`), InputFP: "sha256:00", Codec: journal.JSONCodec, KeyHash: "sha256", Tick: tick})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// finish claims the one due run of a version and settles it done.
func finish(t *testing.T, be backend.Backend, version int) {
	t.Helper()
	cs, _, err := be.Claim(t.Context(), backend.ClaimRequest{Node: "n", Max: 1, Lease: time.Minute, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{"f": {Versions: []backend.ServedVersion{{Version: version}}}}})
	if err != nil || len(cs) != 1 {
		t.Fatalf("claimed %d, %v", len(cs), err)
	}
	now, err := be.Now(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := be.Settle(t.Context(), cs[0].Lease, journal.Settlement{Run: cs[0].Row.ID, Status: journal.RunDone, Output: []byte(`{}`),
		Codec: journal.JSONCodec, Now: now}); err != nil {
		t.Fatal(err)
	}
}

// Read gives the tick as the body reads it, in UTC.
func TestRead(t *testing.T) {
	be := memory.New()
	tick := time.Date(2027, 3, 1, 9, 0, 0, 0, time.FixedZone("east", 7200))
	id := create(t, be, 1, tick)
	v, err := history.Read(t.Context(), be, workflow.RunRef{ID: id})
	if err != nil || v.Run != id || v.Pin != 1 || !v.Tick.Equal(tick) || v.Tick.Location() != time.UTC {
		t.Errorf("%+v, %v", v, err)
	}
	if _, err := history.Read(t.Context(), be, workflow.RunRef{}); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("no run named: %v, want ErrMisuse", err)
	}
	if _, err := history.Read(t.Context(), struct{ backend.Backend }{be}, workflow.RunRef{ID: id}); !errors.Is(err, workflow.ErrUnsupported) {
		t.Errorf("a backend that shows no history: %v, want ErrUnsupported", err)
	}
}

// A queued run has no point, and its errors are those of Read. The rules for a failed run are
// tested in package journal, and ExampleEngine_Reset_failedChild has one over a store.
func TestResetPoints(t *testing.T) {
	be := memory.New()
	id := create(t, be, 1, time.Time{})
	if ps, err := history.ResetPoints(t.Context(), be, workflow.RunRef{ID: id}); err != nil || len(ps) != 0 {
		t.Errorf("of a queued run: %v, %v", ps, err)
	}
	if _, err := history.ResetPoints(t.Context(), struct{ backend.Backend }{be}, workflow.RunRef{ID: id}); !errors.Is(err, workflow.ErrUnsupported) {
		t.Errorf("a backend that shows no history: %v, want ErrUnsupported", err)
	}
}

// All splits the attempts of ended generations into a View each, newest
// first; attempts a reset ended stay in the Past of their own generation, and
// a pruned generation is left out.
func TestAll(t *testing.T) {
	be := memory.New()
	id := create(t, be, 1, time.Time{})
	cut := func(gen, attempt int, continued bool) journal.Stretch {
		return journal.Stretch{Generation: gen, Attempt: attempt, Continued: continued, Instance: string(rune('a' + gen))}
	}
	line := journal.Stretch{Generation: 2, Attempt: 1, Continued: true, Pruned: &journal.PrunedStretch{Stood: true}} // as PruneOld leaves it
	cur := journal.View{Run: id, Generation: 4, Attempt: 2, Pin: 7, PrevPin: 6, Input: []byte("now"), Past: []journal.Stretch{
		cut(1, 1, false), cut(1, 2, true), line, cut(3, 1, true), cut(4, 1, false)}}
	vs, err := history.All(t.Context(), kept{be, cur}, workflow.RunRef{ID: id})
	if err != nil || len(vs) != 3 {
		t.Fatalf("%d views, %v; want generations 4, 3 and 1", len(vs), err)
	}
	if vs[0].Generation != 4 || len(vs[0].Past) != 5 {
		t.Errorf("the first is not what Read returns: %+v", vs[0])
	}
	if g := vs[1]; g.Generation != 3 || g.Instance != "d" || len(g.Past) != 0 || g.Status != journal.RunContinued || g.Input != nil || g.Pin != 6 {
		t.Errorf("generation 3: %+v", g)
	}
	if g := vs[2]; g.Generation != 1 || g.Attempt != 2 || len(g.Past) != 1 || g.Past[0].Attempt != 1 || g.Pin != 0 {
		t.Errorf("generation 1: %+v, want its last attempt, the other in Past, and no version", g)
	}
}

// WriteLive writes live and done runs of each version with a live run, and of
// a version with done runs alone when the program says it has its body.
func TestWriteLive(t *testing.T) {
	be := memory.New()
	create(t, be, 1, time.Time{})
	finish(t, be, 1)
	create(t, be, 2, time.Time{})
	finish(t, be, 2)
	create(t, be, 2, time.Time{})
	create(t, be, 2, time.Time{})
	old := workflow.Define("f", func(workflow.Ctx, struct{}) (struct{}, error) { return struct{}{}, nil }, workflow.Version(1))
	none := []workflow.Definition{}
	for name, c := range map[string]struct {
		flows []workflow.Definition
		opts  []history.LiveOption
		want  int
	}{
		"live versions":     {none, nil, 3},
		"one live, no done": {none, []history.LiveOption{history.PerVersion(1), nil, history.DoneSample(0)}, 1},
		"and own flows":     {[]workflow.Definition{old}, nil, 4},
	} {
		dir := filepath.Join(t.TempDir(), "histories")
		n, err := history.WriteLive(t.Context(), be, dir, c.flows, c.opts...)
		if err != nil || n != c.want {
			t.Errorf("%s: wrote %d, %v, want %d", name, n, err, c.want)
		}
		if fs, err := os.ReadDir(dir); err != nil || len(fs) != c.want {
			t.Errorf("%s: %d files, %v, want %d", name, len(fs), err, c.want)
		}
	}
}

// pruned is a backend on which every run but one is gone when it is read.
type pruned struct {
	*memory.Backend
	left workflow.RunID
}

func (p pruned) View(ctx context.Context, id workflow.RunID) (journal.View, error) {
	if id != p.left {
		return journal.View{}, workflow.ErrNotFound
	}
	return p.Backend.View(ctx, id)
}

// A run that was pruned after the look for live ones is not written, and not
// counted as written.
func TestWriteLiveCountsWhatItWrote(t *testing.T) {
	be, dir := memory.New(), t.TempDir()
	create(t, be, 1, time.Time{})
	left := create(t, be, 1, time.Time{})
	n, err := history.WriteLive(t.Context(), pruned{be, left}, dir, []workflow.Definition{})
	fs, derr := os.ReadDir(dir)
	if err != nil || derr != nil || n != 1 || len(fs) != 1 {
		t.Errorf("counted %d, %d files (%v, %v), want 1 and 1", n, len(fs), err, derr)
	}
}

// unseen is a backend that lists its runs and shows no history.
type unseen struct {
	backend.Backend
	backend.Lister
}

// A backend that shows no history is refused at once, with no run to read too,
// and no directory is made.
func TestWriteLiveNeedsHistories(t *testing.T) {
	be, dir := memory.New(), filepath.Join(t.TempDir(), "histories")
	n, err := history.WriteLive(t.Context(), unseen{be, be}, dir, []workflow.Definition{})
	if n != 0 || !errors.Is(err, workflow.ErrUnsupported) {
		t.Errorf("wrote %d, %v; want ErrUnsupported", n, err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the folder: %v, want none", err)
	}
}

// The files hold real inputs and results: nobody else on the machine reads them.
func TestWriteLiveKeepsItsFilesToTheUser(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no such modes")
	}
	be, dir := memory.New(), filepath.Join(t.TempDir(), "histories")
	create(t, be, 1, time.Time{})
	if n, err := history.WriteLive(t.Context(), be, dir, []workflow.Definition{}); err != nil || n != 1 {
		t.Fatalf("wrote %d, %v; want 1", n, err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil || len(files) != 1 {
		t.Fatalf("files %v, %v; want 1", files, err)
	}
	for _, path := range []string{dir, files[0]} {
		if i, err := os.Stat(path); err != nil || i.Mode().Perm()&0o077 != 0 {
			t.Errorf("%s: %v, %v; want no right for others", filepath.Base(path), i.Mode(), err)
		}
	}
}

// A program that forgets its flows would check less and not know it.
func TestWriteLiveWithoutFlows(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "histories")
	be := memory.New()
	create(t, be, 1, time.Time{})
	n, err := history.WriteLive(t.Context(), be, dir, nil)
	if n != 0 || !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "all the flows") {
		t.Errorf("wrote %d, %v; want ErrMisuse and what to give", n, err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the folder: %v, want none", err)
	}
}

// oneUnread is a backend with one run whose row cannot be read, as sqlstore has for a
// row that is damaged or of a newer release.
type oneUnread struct {
	*memory.Backend
	bad workflow.RunID
}

func (b oneUnread) View(ctx context.Context, id workflow.RunID) (journal.View, error) {
	if id == b.bad {
		return journal.View{}, &backend.DamagedError{Names: []string{string(id)}, Err: errors.New("damaged")}
	}
	return b.Backend.View(ctx, id)
}

// A run that cannot be read is named in the error, and keeps no other history from
// being written.
func TestWriteLivePassesOverARunItCannotRead(t *testing.T) {
	be := memory.New()
	var ids []workflow.RunID
	for v := range 3 { // of three versions
		ids = append(ids, create(t, be, v+1, time.Time{}))
	}
	for _, bad := range ids {
		dir := t.TempDir()
		n, err := history.WriteLive(t.Context(), oneUnread{be, bad}, dir, []workflow.Definition{})
		var damaged *backend.DamagedError
		if n != 2 || !errors.As(err, &damaged) || !slices.Equal(damaged.Names, []string{string(bad)}) || damaged.Err == nil {
			t.Errorf("run %s cannot be read: wrote %d, %v; want the two others and its name", bad, n, err)
		}
		if files, err := os.ReadDir(dir); err != nil || len(files) != 2 {
			t.Errorf("run %s cannot be read: %d files, %v; want 2", bad, len(files), err)
		}
	}
}
