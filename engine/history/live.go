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
}

type liveFunc func(*liveOptions)

func (f liveFunc) liveOpt(o *liveOptions) { f(o) }

// PerVersion is how many live runs of each version WriteLive writes; 20 by
// default.
func PerVersion(n int) LiveOption { return liveFunc(func(o *liveOptions) { o.live = n }) }

// DoneSample is how many done runs of each version WriteLive writes, the last
// ended first; 5 by default.
func DoneSample(n int) LiveOption { return liveFunc(func(o *liveOptions) { o.done = n }) }

// WriteLive writes histories to dir for the replay check, as JSON files named
// as workflowtest.WriteHistory names them: of every version with a live run
// and every version in flows, up to PerVersion live runs and DoneSample done
// ones. A live run waits somewhere, so its history does not reach a call that
// was added after that place; a done one reaches every call. It returns how
// many it wrote.
//
// flows is the very slice the program gives Worker.Register, every version of
// every flow in it, and workflowtest.ReplayDir gets the same. Only it tells of
// a version that has done runs and no live one: a short list writes fewer
// histories, and nothing says so. nil is refused (ErrMisuse). An empty slice
// that is not nil says that this program has no flows, and writes the versions
// with a live run alone.
//
// It needs backend.CapLive and backend.CapView.
func WriteLive(ctx context.Context, be backend.Backend, dir string, flows []workflow.Definition, opts ...LiveOption) (int, error) {
	if flows == nil {
		return 0, fmt.Errorf("%w: WriteLive without flows: give it all the flows the program registers with its worker, or an empty slice for a program that has none", workflow.ErrMisuse)
	}
	o := liveOptions{live: 20, done: 5}
	for _, opt := range opts {
		if opt != nil {
			opt.liveOpt(&o)
		}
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
	for _, v := range withFlows(vs, flows) {
		live, err := ls.Live(ctx, v.Flow, v.Pin, o.live)
		if err != nil {
			return n, err
		}
		done, err := ls.Done(ctx, v.Flow, v.Pin, o.done)
		if err != nil {
			return n, err
		}
		for _, id := range append(live, done...) {
			switch err := writeOne(ctx, be, dir, id); {
			case errors.Is(err, workflow.ErrNotFound): // ended and pruned since the look for it
			case err != nil:
				return n, err
			default:
				n++
			}
		}
	}
	return n, nil
}

// withFlows is vs and the versions of flows that have no live run.
func withFlows(vs []backend.VersionCount, flows []workflow.Definition) []backend.VersionCount {
	out := slices.Clone(vs)
	for _, d := range flows {
		flow, v := d.Name(), max(d.Version(), 1)
		if !slices.ContainsFunc(out, func(c backend.VersionCount) bool { return c.Flow == flow && c.Pin == v }) {
			out = append(out, backend.VersionCount{Flow: flow, Pin: v})
		}
	}
	return out
}

func writeOne(ctx context.Context, be backend.Backend, dir string, id workflow.RunID) error {
	h, err := Read(ctx, be, workflow.RunRef{ID: id})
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
