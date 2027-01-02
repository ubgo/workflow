package libtest_test

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/internal/shares"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/memory"
)

// What a page may say of a run that its history does not.
const (
	pageHidesUndo   = "the page advises on a run whose undo began, and hides that"
	pageResumes     = "the page offers a resume of a run whose undo began"
	pageHidesDoubt  = "the page says that nobody knows whether a call was given back, and Standings says that it stands"
	pageHalf        = "the page says what is left of a call whose refund is done, and Standings says something else"
	pageHidesStands = "the page says that a call was given back, and Standings says that it stands or may"
	pageResets      = "the page offers a reset from a call that is refused for a refund of the run itself"
	pageNoPoint     = "the page offers a reset from a call that is none to reset from"
	pageNoList      = "the page sends a person to the refusal of a reset, and the reset is not refused"
	pageHidesRefund = "the page sends nobody to what a refused reset lists"
)

// What a page said in some life.
const (
	pageUndone  = "the page spoke of an undo"
	pageGave    = "the page spoke of a call that was given back"
	pageDoubts  = "the page spoke of a refund without an answer"
	pagePoint   = "the page named a call to reset from"
	pageForward = "the page sent a person to the refusal of a reset"
	pageBelow   = "the page of a child spoke of a refund"
)

var (
	resetFrom  = regexp.MustCompile(`[Rr]eset it from (\S*[^\s,])`)
	gaveBack   = regexp.MustCompile(`[(,] ?(?:\S+) gave back ([^\s,).]+)[,)]`)
	mayBeBack  = regexp.MustCompile(`(?:Nobody knows|, or) whether \S+ gave back ([^\s,).]+)`)
	halfBack   = regexp.MustCompile(`nobody knows whether all of (\S+) is back`)
	stillRuns  = regexp.MustCompile(`(\S+) still runs, and what it does`)
	someStands = regexp.MustCompile(`did not give back all of (\S+): some`)
	sentToList = "preview a reset first, its refusal lists that"
)

// What the page of a random order advises is so by the history of the order (lives.WordGroup).
// A share (WF_PART) plays the groups of its own.
func TestWhatThePageAdvisesIsSo(t *testing.T) {
	const each = 150 // lives of a group
	ctx := context.Background()
	share, err := shares.Env()
	if err != nil {
		t.Fatal(err)
	}
	var asked []string
	t.Run("groups", func(t *testing.T) {
		heard := make(chan string, len(lives.WordGroups)*9)
		for i, g := range lives.WordGroups {
			if !share.Has(i) {
				continue
			}
			t.Run(g.Name, func(t *testing.T) {
				t.Parallel()
				var all lives.Tally
				said := map[string]bool{}
				for seed := range int64(each) {
					clk := &lives.Clock{}
					db := memory.New(memory.WithClock(clk))
					life := g.Words(t, pageStore(ctx, db, clk), "o", seed)
					for who := range life.Count {
						said[who] = true
					}
					all.Add(life)
				}
				all.Report(t, nil)
				for _, who := range []string{pageUndone, pageGave, pageDoubts, pagePoint, pageForward, pageBelow} {
					if said[who] {
						heard <- who
					}
				}
			})
		}
		t.Cleanup(func() {
			close(heard)
			for who := range heard {
				asked = append(asked, who)
			}
		})
	})
	if share.Of > 1 { // what one share has not, another has: the whole, on the memory store, is held to all
		return
	}
	for _, who := range []string{pageUndone, pageGave, pageDoubts, pagePoint, pageForward, pageBelow} {
		if !slices.Contains(asked, who) {
			t.Errorf("no life had %q, so nothing was proven about it", who)
		}
	}
}

// pageStore is the memory store as the lives need it, with the page of an admin beside it.
func pageStore(ctx context.Context, db *memory.Backend, clk *lives.Clock) lives.WordStore {
	eng := engine.New(db, engine.Clock(clk))
	return lives.WordStore{
		InlineStore: db.Inline(),
		Clock:       clk,
		Prune: func(before time.Time, n int) error {
			_, err := db.Prune(ctx, backend.PruneRequest{Before: before, N: n})
			return err
		},
		Cancel: func(run workflow.RunID) error {
			_, err := db.Cancel(ctx, run)
			return err
		},
		Move: func(run workflow.RunID, version int) error { return db.Move(ctx, run, version) },
		Page: func(run workflow.RunID) (agree.Report, error) { return holdPage(ctx, eng, run) },
	}
}

// holdPage holds the advice on the page of the run, and of each run below it, to their history.
func holdPage(ctx context.Context, eng *engine.Engine, run workflow.RunID) (report agree.Report, err error) {
	d, err := admin.New(eng).Run(ctx, run)
	if err != nil {
		return report, err
	}
	for _, c := range d.Children {
		below, err := holdPage(ctx, eng, c.Run)
		if err != nil && !errors.Is(err, workflow.ErrNotFound) { // a prune took it
			return report, err
		}
		report.Found, report.Asked = append(report.Found, below.Found...), append(report.Asked, below.Asked...)
	}
	if d.Advice == nil {
		return report, nil
	}
	read := func(id journal.RunID) (journal.View, error) {
		return history.Read(ctx, eng.Backend(), workflow.RunRef{ID: id})
	}
	v, err := read(run)
	if err != nil {
		return report, err
	}
	var all []journal.Standing
	if err := journal.Standings(read, run, func(x journal.Standing) error {
		all = append(all, x)
		return nil
	}); err != nil {
		return report, err
	}
	p := page{v: v, read: read, all: all, text: d.Advice.Summary, report: report}
	for _, s := range d.Advice.Steps {
		p.text += "\n" + s.Title + ". " + s.Detail
	}
	p.holdUndo(d.Advice)
	p.holdCalls()
	p.holdHalf()
	p.holdResets(d.Advice)
	return p.report, nil
}

// page is the advice on one page, and what the history says.
type page struct {
	v      journal.View
	read   journal.ReadRun
	all    []journal.Standing
	text   string // all that the page says
	report agree.Report
}

func (p *page) say(kind, how string) {
	p.report.Found = append(p.report.Found, agree.Contradiction{Kind: kind, How: how + "\nthe page of " + string(p.v.Run) + ": " + p.text})
}

// standsAt are the calls of the newest attempt under the key, and all that is below them.
func (p *page) standsAt(key string) (out []journal.Standing) {
	path := agree.PathOf(key)
	for _, x := range p.all {
		own := x.Generation == p.v.Generation && x.Attempt == p.v.Attempt
		if at := agree.PathOf(x.Path); x.Path == "" && own && x.Record.Key == key || at == path || agree.IsBelow(at, path) {
			out = append(out, x)
		}
	}
	return out
}

func (p *page) holdUndo(a *admin.Advice) {
	if _, holds := p.v.UndoHolds(); !holds {
		return
	}
	p.report.Asked = append(p.report.Asked, pageUndone)
	if !strings.Contains(a.Summary, "undo") {
		p.say(pageHidesUndo, "the summary")
	}
	if slices.ContainsFunc(a.Steps, func(s admin.Step) bool { return s.Op == admin.OpResume }) {
		p.say(pageResumes, "a step")
	}
}

// holdCalls holds what the page says of single calls.
func (p *page) holdCalls() {
	if p.v.Parent != nil && (strings.Contains(p.text, "This run gave something back (") || strings.Contains(p.text, "obody knows whether ")) {
		p.report.Asked = append(p.report.Asked, pageBelow)
	}
	for _, m := range gaveBack.FindAllStringSubmatch(p.text, -1) {
		p.report.Asked = append(p.report.Asked, pageGave)
		for _, x := range p.standsAt(m[1]) {
			if x.Word != journal.UndoneDone && !x.Live && !x.Gone {
				p.say(pageHidesStands, fmt.Sprintf("%s: %q of %s/%s", m[1], x.Word, x.Path, x.Record.Key))
			}
		}
	}
	for _, m := range append(mayBeBack.FindAllStringSubmatch(p.text, -1), halfBack.FindAllStringSubmatch(p.text, -1)...) {
		p.report.Asked = append(p.report.Asked, pageDoubts)
		at := p.standsAt(m[1])
		isMore := slices.ContainsFunc([]*regexp.Regexp{stillRuns, someStands}, func(words *regexp.Regexp) bool { // holdHalf holds it
			return slices.ContainsFunc(words.FindAllStringSubmatch(p.text, -1), func(said []string) bool { return said[1] == m[1] })
		})
		if len(at) > 0 && !isMore && !slices.ContainsFunc(at, func(x journal.Standing) bool { return x.Word != "" || x.Gone }) {
			p.say(pageHidesDoubt, m[1])
		}
	}
}

// holdHalf holds what the page says of a call whose refund is done, when the history says more.
func (p *page) holdHalf() {
	for _, c := range []struct {
		words *regexp.Regexp
		isSo  func(x journal.Standing) bool
	}{
		{stillRuns, func(x journal.Standing) bool { return x.Live }},
		{someStands, func(x journal.Standing) bool { return x.Word == "" && !x.Live && !x.Gone }},
	} {
		for _, m := range c.words.FindAllStringSubmatch(p.text, -1) {
			p.report.Asked = append(p.report.Asked, pageDoubts)
			if !slices.ContainsFunc(p.standsAt(m[1]), c.isSo) {
				p.say(pageHalf, m[1])
			}
		}
	}
}

// holdResets asks for each reset that the page names.
func (p *page) holdResets(a *admin.Advice) {
	_, refused := journal.PlanReset(p.v, journal.ResetRequest{From: journal.FromStart}, p.read)
	var no *journal.ForwardError
	isRefused := errors.As(refused, &no)
	if strings.Contains(p.text, sentToList) {
		p.report.Asked = append(p.report.Asked, pageForward)
		if !isRefused {
			p.say(pageNoList, fmt.Sprint(refused))
		}
	}
	if isRefused && !p.pointsOn(a) {
		p.say(pageHidesRefund, no.Error())
	}
	for _, s := range a.Steps {
		m := resetFrom.FindStringSubmatch(s.Title)
		if s.Op != admin.OpReset || m == nil || !strings.ContainsAny(m[1], "#~") {
			continue
		}
		p.report.Asked = append(p.report.Asked, pagePoint)
		_, err := journal.PlanReset(p.v, journal.ResetRequest{From: m[1]}, p.read)
		switch isQuestion := strings.Contains(fmt.Sprint(err), "makes a new child that does everything again"); {
		case err == nil || isQuestion:
		case strings.Contains(err.Error(), " took the end of child "):
			if !strings.Contains(a.Summary, "once the run above took the end of this one") {
				p.say(pageNoPoint, m[1]+": "+err.Error())
			}
		case !errors.As(err, &no):
			p.say(pageNoPoint, m[1]+": "+err.Error())
		case p.v.Parent == nil && !strings.Contains(s.Detail, "It is refused when a child it would start again gave something back"):
			p.say(pageResets, m[1]+": "+err.Error())
		case p.v.Parent == nil && slices.ContainsFunc(no.Why, func(b journal.Blocker) bool { return p.isOwn(b.Text) }):
			p.say(pageResets, m[1]+": "+err.Error())
		}
	}
}

// pointsOn reports whether the page sends a person to a preview, to the undo or to the error, each of
// which names what is in doubt.
func (p *page) pointsOn(a *admin.Advice) bool {
	_, holds := p.v.UndoHolds()
	says := func(words string) bool { return strings.Contains(p.text, words) }
	return holds || says(sentToList) || says("The refusal lists what was given back") || says("Preview the reset first") ||
		slices.ContainsFunc(a.Steps, func(s admin.Step) bool { return strings.HasPrefix(s.Title, "Read the error") })
}

// isOwn reports whether the reason begins with a refund that the run itself made.
func (p *page) isOwn(why string) bool {
	return slices.ContainsFunc(p.v.Records, func(r journal.Record) bool { return r.Compensates != "" && strings.HasPrefix(why, r.Key+" ") })
}
