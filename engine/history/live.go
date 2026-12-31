package history

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
)

// LiveOption changes how many histories WriteLive writes.
type LiveOption interface{ liveOpt(*liveOptions) }

type liveOptions struct {
	live, done int
}

type liveFunc func(*liveOptions)

func (f liveFunc) liveOpt(o *liveOptions) { f(o) }

// PerVersion is how many runs that have not ended WriteLive writes for each
// version. The default is 20.
func PerVersion(n int) LiveOption { return liveFunc(func(o *liveOptions) { o.live = n }) }

// DoneSample is how many done runs WriteLive writes for each version, those that
// ended last. The default is 5.
func DoneSample(n int) LiveOption { return liveFunc(func(o *liveOptions) { o.done = n }) }

// WriteLive saves histories of real runs to the directory dir, one JSON file
// each, and returns how many. Run it against production before a release, and
// let workflowtest.ReplayDir run the new code over the files: that shows a
// change that would stop runs. A run that has not ended waits somewhere, so its
// history does not reach a call added after that place; a done one reaches every
// call. So it writes both kinds, for every version that has a run that has not
// ended and for every version in flows.
//
// flows must be the very list the program gives to Worker.Register, with all
// versions of all flows, and ReplayDir gets the same one. When a version is left
// out, its done runs are not written and no error says so. nil is refused with
// ErrMisuse; a program that has no flows gives an empty list.
//
// It returns ErrUnsupported when the backend cannot list runs or show histories
// (backend.CapLive, backend.CapView), before it makes anything. A run that cannot be
// read stops no other: the count of the files then comes with a
// *backend.DamagedError that names such runs. After any other error the files written
// so far are complete.
//
// The files hold the real inputs and results of the runs, so only the user who
// runs this can read them: a new file has the mode 0600 and a new directory 0700.
// A file or directory that is there already keeps its own.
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
	ls, err := backend.As[backend.Lister](be, backend.CapLive)
	if err != nil {
		return 0, err
	}
	if _, err := backend.As[backend.Viewer](be, backend.CapView); err != nil { // each Read needs it: with no runs none would say so
		return 0, err
	}
	vs, err := be.Versions(ctx)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return 0, err
	}
	n := 0
	var unread backend.DamagedError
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
			var damaged *backend.DamagedError
			switch err := writeOne(ctx, be, dir, id); {
			case errors.Is(err, workflow.ErrNotFound): // ended and pruned since the look for it
			case errors.As(err, &damaged):
				unread.Names, unread.Err = append(unread.Names, damaged.Names...), cmp.Or(unread.Err, damaged.Err)
			case err != nil:
				return n, err
			default:
				n++
			}
		}
	}
	if len(unread.Names) > 0 {
		return n, &unread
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
	// The file has real inputs and results, which are for no other user.
	return os.WriteFile(filepath.Join(dir, hostkit.HistoryFile(h, string(h.Instance))), append(b, '\n'), 0o600)
}
