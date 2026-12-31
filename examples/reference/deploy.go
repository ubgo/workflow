package reference

import (
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/undo"
)

// Release is what to put on a server: a branch or a tag of an app.
type Release struct {
	App     string `json:"app"`
	Version string `json:"version"`
}

// Containers are the two containers of one release.
type Containers struct {
	App string `json:"app"`
	Web string `json:"web"`
	API string `json:"api"`
}

// Step is a deploy action: it can rehearse itself, it sends its CallKey, and
// it says whether it only looks and whether it can be undone.
type Step[In any] struct {
	Service[In, string]
	plan  *[]string
	looks bool // it changes nothing
	final bool // it has no undo
}

// ReadOnly says that there is nothing to undo and nothing to fear in a second
// try.
func (s Step[In]) ReadOnly() bool { return s.looks }

// CanDryRun implements workflow.DryRunner.
func (Step[In]) CanDryRun() bool { return true }

// DryRun implements workflow.DryRunner: it says what it would do, and answers
// what it would answer, so the steps after it can say what they would do.
// Branches rehearse at the same time, so it takes the shop's lock.
func (s Step[In]) DryRun(_ context.Context, in In) (string, error) {
	s.shop.mu.Lock()
	defer s.shop.mu.Unlock()
	*s.plan = append(*s.plan, fmt.Sprintf("would %s %v", s.name, in))
	return s.do(in, 0), nil
}

// CanUndo implements undo.Undoer.
func (s Step[In]) CanUndo() bool { return !s.looks && !s.final }

// Undo implements undo.Undoer. It has a CallKey of its own, so an undo that is
// tried again is done once too.
func (s Step[In]) Undo(ctx context.Context, in In, out string) error {
	_, err := service(s.shop, "undo "+s.name, func(In, int) string { return out }).Run(ctx, in)
	return err
}

// steps are the actions of a deploy.
type steps struct {
	commit, build Step[Release]
	start         Step[Containers]
	healthy       Step[string]
	traffic       Step[string]
	stopOld       Step[string]
}

func deploySteps(s *Shop, plan *[]string) steps {
	image := func(r Release, _ int) string { return r.App + ":" + r.Version }
	same := func(app string, _ int) string { return app }
	return steps{
		commit:  Step[Release]{Service: service(s, "git.commit", func(r Release, _ int) string { return r.Version + "-3f9a" }), plan: plan, looks: true},
		build:   Step[Release]{Service: service(s, "docker.build", image), plan: plan},
		start:   Step[Containers]{Service: service(s, "docker.start", func(c Containers, _ int) string { return c.App + "-new" }), plan: plan},
		healthy: Step[string]{Service: service(s, "docker.healthy", same), plan: plan, looks: true},
		traffic: Step[string]{Service: service(s, "proxy.route", same), plan: plan},
		stopOld: Step[string]{Service: service(s, "docker.stop-old", same), plan: plan, final: true}, // the old version is gone
	}
}

// Deploy builds two images side by side, starts the new version next to the
// old one and waits until it is healthy, asks before it goes on, moves the
// traffic and stops the old version. Until the traffic moves, the old
// version serves, whatever fails.
//
// On a laptop it runs with RunInline and a file store, so a deploy that was
// killed goes on where it was. workflow.DryRun prints the plan into plan, and
// undo.Run with DeployUndo takes a deploy back.
func Deploy(s *Shop, plan *[]string) workflow.Flow[Release, string] {
	do := deploySteps(s, plan)
	return workflow.Define("deploy", func(ctx workflow.Ctx, r Release) (string, error) {
		commit, err := workflow.Do(ctx, "commit", do.commit, r, inTime)
		if err != nil {
			return "", err
		}
		web := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Do(ctx, "build-web", do.build, Release{r.App + "-web", commit}, workflow.Timeout(15*time.Minute))
		})
		api := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Do(ctx, "build-api", do.build, Release{r.App + "-api", commit}, workflow.Timeout(15*time.Minute))
		})
		images := Containers{App: r.App}
		if images.Web, err = web.Get(ctx); err != nil {
			return "", err
		}
		if images.API, err = api.Get(ctx); err != nil {
			return "", err
		}
		app, err := workflow.Do(ctx, "start", do.start, images, inTime)
		if err != nil {
			return "", err
		}
		again := workflow.Retry(workflow.RetryPolicy{Attempts: 10, Initial: time.Second, Max: 10 * time.Second})
		if _, err := workflow.Do(ctx, "healthy", do.healthy, app, inTime, again); err != nil {
			return "", err // the old version is still serving
		}
		if err := workflow.Event(ctx, "ask", "switch "+r.App+" to "+r.Version+"?"); err != nil {
			return "", err
		}
		d, err := workflow.Wait(ctx, "go-ahead", Approval)
		if err != nil || !d.Approved {
			return "stopped", err
		}
		if _, err := workflow.Do(ctx, "traffic", do.traffic, app, inTime); err != nil {
			return "", err
		}
		_, err = workflow.Do(ctx, "stop-old", do.stopOld, app, inTime)
		return app, err
	}, workflow.Accepts(Approval))
}

// DeployUndo are the actions undo.Run needs to take a deploy back: they remove
// the new images and the new version, and move the traffic back. Stopping the
// old version cannot be undone, so undo refuses a finished deploy until the
// caller has started the old version by hand and names the call with
// undo.Skip("stop-old#0").
func DeployUndo(s *Shop) []undo.Action {
	do := deploySteps(s, nil)
	all := undoable(nil, do.commit)
	all = undoable(all, do.build)
	all = undoable(all, do.start)
	all = undoable(all, do.healthy)
	all = undoable(all, do.traffic)
	return undoable(all, do.stopOld)
}

func undoable[In any](all []undo.Action, s Step[In]) []undo.Action {
	if u, ok := undo.Undoable(s); ok {
		return append(all, u)
	}
	return all
}
