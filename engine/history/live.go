package history

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// LiveOption says what WriteLive writes.
type LiveOption interface{ liveOpt(*liveOptions) }

type liveOptions struct {
	live, done int
	bodies     []workflow.Definition
}

type liveFunc func(*liveOptions)

func (f liveFunc) liveOpt(o *liveOptions) { f(o) }

// PerVersion is how many live runs of each version WriteLive writes; 20 by
// default.
func PerVersion(n int) LiveOption { return liveFunc(func(o *liveOptions) { o.live = n }) }

// DoneSample is how many done runs of each version WriteLive writes, the last
// ended first; 5 by default.
func DoneSample(n int) LiveOption { return liveFunc(func(o *liveOptions) { o.done = n }) }

// Bodies are the flows the program has bodies for, as it registers them with
// its worker: done runs of their versions are written though no live run is
// pinned to them. Without it only versions with a live run are.
func Bodies(defs ...workflow.Definition) LiveOption {
	return liveFunc(func(o *liveOptions) { o.bodies = append(o.bodies, defs...) })
}

// WriteLive writes histories to dir for the replay check, as JSON files named as
// workflowtest.WriteHistory names them: of every version with a live run and
// every version named with Bodies, up to PerVersion live runs and
// DoneSample done ones. A live run waits somewhere, so its history does not
// reach a call that was added after that place; a done one reaches every call.
// It returns how many it wrote. It needs backend.CapLive and backend.CapView.
func WriteLive(ctx context.Context, be backend.Backend, dir string, opts ...LiveOption) (int, error) {
	o := liveOptions{live: 20, done: 5}
	for _, opt := range opts {
		opt.liveOpt(&o)
	}
	ls, ok := be.(backend.Lister)
	if !ok || !backend.Has(be, backend.CapLive) {
		return 0, backend.Unsupported(backend.CapLive)
	}
	vs, err := be.Versions(ctx)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, err
	}
	n := 0
	for _, v := range withBodies(vs, o.bodies) {
		live, err := ls.Live(ctx, v.Flow, v.Pin, o.live)
		if err != nil {
			return n, err
		}
		done, err := ls.Done(ctx, v.Flow, v.Pin, o.done)
		if err != nil {
			return n, err
		}
		for _, id := range append(live, done...) {
			if err := writeOne(ctx, be, dir, id); err != nil {
				return n, err
			}
			n++
		}
	}
	return n, nil
}

// withBodies is vs and the versions of defs that have no live run.
func withBodies(vs []backend.VersionCount, defs []workflow.Definition) []backend.VersionCount {
	out := slices.Clone(vs)
	for _, d := range defs {
		flow, v := d.Name(), max(d.Version(), 1)
		if !slices.ContainsFunc(out, func(c backend.VersionCount) bool { return c.Flow == flow && c.Pin == v }) {
			out = append(out, backend.VersionCount{Flow: flow, Pin: v})
		}
	}
	return out
}

func writeOne(ctx context.Context, be backend.Backend, dir string, id workflow.RunID) error {
	h, err := Read(ctx, be, workflow.RunRef{ID: id})
	if errors.Is(err, workflow.ErrNotFound) { // ended and pruned since the count
		return nil
	}
	if err != nil {
		return err
	}
	h.Past, h.Page = nil, nil // a replay never reads older attempts
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	name := fmt.Sprintf("%s.v%d.%s.json", h.Flow, h.Pin, h.Instance) // workflowtest.WriteHistory's name
	return os.WriteFile(filepath.Join(dir, name), append(b, '\n'), 0o644)
}
