package engine_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

type cl struct {
	key, label string
	run        workflow.RunID
	try        int
	back, yes  bool
}

type life struct {
	mu    sync.Mutex
	r     *rig
	rnd   *rand.Rand
	log   []string
	paid  []*cl
	ans   map[string]string
	order workflow.RunRef
	alone map[workflow.RunID]bool // runs the operator reset by themselves: what they charge is his own act
	fault string
	kind  string
	over  bool // it goes no further: the operator made a new order
	conf  struct{ leaf, leafOpt, leafWait, own, ownOpt, ownWait, void, voidOpt, voidWait, payOpt, months, top, tries, items int }
}

func (g *life) l(s string, a ...any) { g.log = append(g.log, fmt.Sprintf(s, a...)) }
func (g *life) bad(kind, s string, a ...any) {
	if g.fault == "" {
		g.kind, g.fault = kind, fmt.Sprintf(s, a...)
		g.l("!!! %s: %s", kind, g.fault)
	}
}
func (g *life) n(k int) int { g.mu.Lock(); defer g.mu.Unlock(); return g.rnd.Intn(k) }

func (g *life) try(id workflow.RunID) int {
	v, err := history.Read(g.r.ctx, g.r.eng.Backend(), workflow.RunRef{ID: id})
	if err != nil {
		return -1
	}
	return v.Attempt
}

func workflowGen(g *life, id workflow.RunID) int {
	v, _ := history.Read(g.r.ctx, g.r.eng.Backend(), workflow.RunRef{ID: id})
	return v.Generation
}

var errGone = errors.New("the reply was lost")

func (g *life) charge(ctx context.Context, run workflow.RunID, label string) (out, error) {
	k, _ := workflow.CallKey(ctx)
	try, alone := g.try(run), g.below(run)
	g.r.fk.Advance(time.Millisecond)
	defer g.r.fk.Advance(time.Millisecond)
	g.mu.Lock()
	defer g.mu.Unlock()
	switch g.ans[k] {
	case "ok":
		for _, c := range g.paid {
			if c.key == k {
				c.run, c.try = run, try
				g.l("  charge %s %s a%d: stored (back %v)", label, run, try, c.back)
			}
		}
		return out{}, nil
	case "no":
		return out{}, workflow.Permanent(errors.New("no"))
	}
	x := g.rnd.Intn(10)
	if x == 0 {
		g.ans[k] = "no"
		g.l("  charge %s: no", label)
		return out{}, workflow.Permanent(errors.New("no"))
	}
	if x == 1 {
		g.l("  charge %s: lost, not made", label)
		return out{}, errGone
	}
	for _, c := range g.paid {
		if c.label == label && !c.back && !c.yes && !alone {
			g.bad("twice", "%s charged under %s while %s of %s a%d stands", label, k, c.key, c.run, c.try)
		}
	}
	g.ans[k] = "ok"
	g.paid = append(g.paid, &cl{key: k, label: label, run: run, try: try, yes: alone})
	g.l("  charge %s %s a%d: made", label, run, try)
	if x == 2 {
		g.l("  (reply lost)")
		return out{}, errGone
	}
	return out{}, nil
}

// tree are the charges of the last attempt of a run and those it called.
func (g *life) tree(id workflow.RunID, deep bool) (cs []*cl) {
	v, err := history.Read(g.r.ctx, g.r.eng.Backend(), workflow.RunRef{ID: id})
	if err != nil {
		return nil
	}
	g.mu.Lock()
	for _, c := range g.paid {
		if c.run == id && c.try == v.Attempt {
			cs = append(cs, c)
		}
	}
	g.mu.Unlock()
	if deep {
		kids := slices.Clone(v.Children)
		for _, p := range v.Past {
			if p.Continued && p.Attempt == v.Attempt {
				kids = append(kids, p.Children...)
			}
		}
		for _, k := range kids {
			cs = append(cs, g.tree(k.Run, true)...)
		}
	}
	return cs
}

func (g *life) refund(ctx context.Context, who string, id workflow.RunID, deep bool) (out, error) {
	k, _ := workflow.CallKey(ctx)
	cs := g.tree(id, deep)
	if gen := workflowGen(g, id); who == "own" {
		cs = slices.DeleteFunc(cs, func(c *cl) bool { return strings.Contains(c.label, "+") != (gen == 2) })
	}
	g.r.fk.Advance(time.Millisecond)
	defer g.r.fk.Advance(time.Millisecond)
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ans[k] == "ok" {
		g.l("  %s of %s: stored", who, id)
		return out{}, nil
	}
	x := g.rnd.Intn(8)
	switch x {
	case 0:
		g.l("  %s of %s: no", who, id)
		return out{}, workflow.Permanent(errors.New("no"))
	case 1, 2:
		g.l("  %s of %s: lost, not made", who, id)
		return out{}, errGone
	}
	n := 0
	for _, c := range cs {
		if !c.back {
			c.back = true
			n++
		}
	}
	g.ans[k] = "ok"
	g.l("  %s of %s: gave back %d", who, id, n)
	if x == 3 {
		g.l("  (reply lost)")
		return out{}, errGone
	}
	return out{}, nil
}

func (g *life) chance(ctx workflow.Ctx, id string, k int) error {
	return ro(ctx, id, func() error {
		if g.n(k) == 0 {
			g.mu.Lock()
			g.l("  %s fails", id)
			g.mu.Unlock()
			return errC
		}
		return nil
	})
}

func childOpts(k int) (o []workflow.ChildOption) {
	if k&1 != 0 {
		o = append(o, workflow.Timeout(time.Minute))
	}
	if k&2 != 0 {
		o = append(o, workflow.Detach())
	}
	return o
}

var sigGo = workflow.NewSignal[in]("go")

func (g *life) flows() []workflow.Definition {
	once := workflow.Retry(workflow.RetryPolicy{Attempts: g.conf.tries, Initial: 10 * time.Second})
	wait := func(ctx workflow.Ctx, on int) error {
		if on == 0 {
			return nil
		}
		_, err := workflow.Wait(ctx, "gate", sigGo)
		return err
	}
	leaf := workflow.Define("lf-leaf", func(ctx workflow.Ctx, v in) (out, error) {
		if err := wait(ctx, g.conf.leafWait); err != nil {
			return out{}, err
		}
		run := workflow.Info(ctx).Ref.ID
		return workflow.Do(ctx, "card", keyedFn{"card", func(c context.Context, v in) (out, error) { return g.charge(c, run, "leaf/"+v.ID) }}, v, once)
	}, workflow.Accepts(sigGo))
	type ref struct{ Run, V string }
	_ = ref{}
	backFlow := workflow.Define("lf-back", func(ctx workflow.Ctx, v in) (out, error) {
		if err := wait(ctx, g.conf.ownWait); err != nil {
			return out{}, err
		}
		who, deep := "own", false
		if strings.HasPrefix(v.ID, "void:") {
			who, deep = "void", true
		}
		id := workflow.RunID(v.ID[strings.Index(v.ID, ":")+1:])
		o, err := workflow.Do(ctx, "back", keyedFn{"back", func(c context.Context, _ in) (out, error) { return g.refund(c, who, id, deep) }}, v, once)
		if err != nil {
			return o, err
		}
		return o, g.chance(ctx, "receipt", 6)
	}, workflow.Accepts(sigGo))
	undo := func(c workflow.Ctx, how, opt int, who string, id workflow.RunID) {
		v := in{ID: who + ":" + string(id)}
		if how == 1 {
			_, _ = workflow.Do(c, who, keyedFn{who, func(c context.Context, _ in) (out, error) { return g.refund(c, who, id, who == "void") }}, v, once)
		} else if how == 2 {
			_, _ = workflow.Call(c, who, backFlow, v, childOpts(opt)...)
		}
	}
	var self workflow.Flow[in, out]
	pay := workflow.Define("lf-pay", func(ctx workflow.Ctx, v in) (out, error) {
		run := workflow.Info(ctx).Ref.ID
		q, err := workflow.Run(ctx, "quote", func(context.Context) (string, error) { return strconv.Itoa(90 + 10*(g.n(3)/2)), nil }, workflow.ReadOnly())
		if err != nil {
			return out{}, err
		}
		_, err = workflow.Do(ctx, "card", keyedFn{"card", func(c context.Context, x in) (out, error) { return g.charge(c, run, "pay/"+x.ID) }}, in{ID: v.ID + "/" + q}, once)
		if err != nil {
			return out{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		switch g.conf.leaf {
		case 1:
			_, err = workflow.Call(ctx, "leaf", leaf, v, childOpts(g.conf.leafOpt)...)
		case 2:
			items := []in{v}
			if g.conf.items == 1 {
				items = append(items, in{ID: v.ID + "x"})
			}
			var sp workflow.Group[out]
			if g.conf.leafOpt&2 != 0 {
				sp, err = workflow.Spawn(ctx, "leaves", leaf, items, workflow.Detach())
			} else {
				sp, err = workflow.Spawn(ctx, "leaves", leaf, items)
			}
			if err == nil && g.conf.leafOpt&1 != 0 {
				var res workflow.GroupResult[out]
				if res, err = workflow.Wait(ctx, "all", sp.Done()); err == nil && res.Failed > 0 {
					err = errors.New("a leaf failed")
				}
			}
		}
		if err == nil {
			err = g.chance(ctx, "label", 3)
		}
		if err != nil {
			undo(workflow.Compensating(ctx, paid), g.conf.own, g.conf.ownOpt, "own", run)
			return out{}, err
		}
		if g.conf.months == 1 && !strings.HasSuffix(v.ID, "+") {
			return out{}, self.ContinueAsNew(ctx, in{ID: v.ID + "+"})
		}
		return out{}, nil
	})
	self = pay
	order := workflow.Define("lf-order", func(ctx workflow.Ctx, v in) (out, error) {
		if err := g.chance(ctx, "stock", 20); err != nil {
			return out{}, err
		}
		cart, err := workflow.Run(ctx, "cart", func(context.Context) (string, error) { return []string{"A", "A", "A", "A", "B"}[g.n(5)], nil }, workflow.ReadOnly())
		if err != nil {
			return out{}, err
		}
		_, err = workflow.Call(ctx, "pay", pay, in{ID: cart}, childOpts(g.conf.payOpt)...)
		paid, _ := workflow.LastCall(ctx)
		if err == nil {
			err = g.chance(ctx, "courier", 2)
		}
		me := workflow.Info(ctx).Ref.ID
		kid := func() workflow.RunID {
			ov, _ := history.Read(g.r.ctx, g.r.eng.Backend(), workflow.RunRef{ID: me})
			for _, l := range slices.Backward(ov.Children) {
				if l.Record == paid.Key() {
					return l.Run
				}
			}
			return ""
		}
		if err != nil {
			undo(workflow.Compensating(ctx, paid), g.conf.void, g.conf.voidOpt, "void", kid())
			return out{}, err
		}
		cs := g.tree(kid(), false)
		g.mu.Lock()
		for _, c := range cs {
			if c.back {
				g.bad("shipped unpaid", "%s of %s a%d was given back", c.label, c.run, c.try)
			}
		}
		g.l("  shipped")
		g.mu.Unlock()
		return out{}, g.chance(ctx, "close", 3)
	})
	top := workflow.Define("lf-top", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Call(ctx, "order", order, v); err != nil {
			return out{}, err
		}
		return out{}, g.chance(ctx, "bill", 3)
	})
	return defs(leaf, backFlow, pay, order, top)
}

// listed holds a refusal to the provider: what nobody gave back is on its list,
// and not as given back, and what it says was given back was (g.mu held).
func (g *life) listed(no *journal.ForwardError) {
	for _, c := range g.paid {
		if !c.back && !slices.ContainsFunc(no.Effects, func(e journal.Effect) bool { return e.Run == c.run && e.State != journal.EffectGivenBack }) {
			g.bad("not on the list", "%s of %s stands: %v", c.key, c.run, no)
		}
	}
	for _, e := range no.Effects {
		of := slices.DeleteFunc(slices.Clone(g.paid), func(c *cl) bool { return c.run != e.Run || c.try != e.Attempt }) // none: the charge was never made
		if e.State == journal.EffectGivenBack && len(of) > 0 && !slices.ContainsFunc(of, func(c *cl) bool { return c.back }) {
			g.bad("not given back", "%v: %v", e, no)
		}
	}
}

func (g *life) reset(run workflow.RunID, req journal.ResetRequest) error {
	flow := ""
	err := g.r.eng.Reset(g.r.ctx, workflow.RunRef{Flow: flow, ID: run}, req)
	g.mu.Lock()
	defer g.mu.Unlock()
	if err == nil && run != g.order.ID {
		g.lone(run)
	}
	g.l("== reset %s from %s next %q kd %v: %v", run, req.From, req.NextKey, req.KeepDone, err)
	var no *journal.ForwardError
	if errors.As(err, &no) {
		g.listed(no)
	}
	if err == nil && len(req.NextKey) > 0 {
		for _, c := range g.paid {
			c.yes = true
		}
	}
	return err
}

var offersAny = regexp.MustCompile(`reset (?:run (\S+) )?from (\S+) with (?:NextKey\(([^)]*)\))?(?: and )?(KeepDone)?`)
var sendsAgain = regexp.MustCompile(`reset from (\S+)( with KeepDone)?, which (?:sends it again|was made after)`)

func unq(s string) (o []string) {
	for _, q := range strings.Split(s, ", ") {
		if q != "" {
			o = append(o, strings.Trim(q, `"`))
		}
	}
	return o
}

// follow follows the words until a reset is accepted, or a new order is the only
// way on.
func (g *life) follow(run workflow.RunID, msg string) bool {
	for i := 0; i < 10; i++ {
		type of struct {
			run workflow.RunID
			req journal.ResetRequest
		}
		var all []of
		if strings.Contains(msg, "only goes forward") {
			for _, m := range sendsAgain.FindAllStringSubmatch(msg, -1) {
				all = append(all, of{run, journal.ResetRequest{From: m[1], KeepDone: m[2] != ""}})
			}
			if len(all) == 0 || g.n(3) == 0 {
				g.mu.Lock()
				g.over = run == g.order.ID
				g.l("== a new order")
				g.mu.Unlock()
				return false
			}
		}
		for _, m := range offersAny.FindAllStringSubmatch(msg, -1) {
			o := of{run, journal.ResetRequest{From: m[2], NextKey: unq(m[3]), KeepDone: m[4] != ""}}
			if m[1] != "" {
				o.run = workflow.RunID(m[1])
			}
			all = append(all, o)
		}
		if len(all) == 0 {
			g.mu.Lock()
			g.bad("no way on", "%s", msg)
			g.mu.Unlock()
			return false
		}
		pick := all[0]
		if len(all) > 1 && all[1].run != all[0].run && all[1].run == g.order.ID && g.n(2) == 0 {
			pick = all[1]
		}
		err := g.reset(pick.run, pick.req)
		if err == nil || errors.Is(err, journal.ErrLeaseLost) || errors.Is(err, workflow.ErrRunEnded) {
			return true
		}
		msg, run = err.Error(), pick.run
		if strings.Contains(msg, "took the end of") {
			return true
		}
	}
	g.mu.Lock()
	g.bad("never ends", "%s", msg)
	g.mu.Unlock()
	return false
}

// below reports whether an operator reset a run, or one above it, by itself.
func (g *life) below(run workflow.RunID) bool {
	for run != "" {
		g.mu.Lock()
		is := g.alone[run]
		g.mu.Unlock()
		v, err := history.Read(g.r.ctx, g.r.eng.Backend(), workflow.RunRef{ID: run})
		if is || err != nil || v.Parent == nil {
			return is
		}
		run = v.Parent.Run
	}
	return false
}

// lone marks a run and those below it.
func (g *life) lone(run workflow.RunID) {
	g.alone[run] = true
	if v, err := history.Read(g.r.ctx, g.r.eng.Backend(), workflow.RunRef{ID: run}); err == nil {
		for _, s := range append([]journal.Stretch{{Children: v.Children}}, v.Past...) {
			for _, l := range s.Children {
				g.lone(l.Run)
			}
		}
	}
}

func (g *life) poke() {
	for _, f := range []string{"lf-leaf", "lf-back"} {
		for _, x := range g.r.runsOf(f) {
			if x.Status == journal.RunWaiting && g.n(2) == 0 {
				err := workflow.Send(g.r.ctx, g.r.eng, workflow.RunRef{Flow: f, ID: x.ID}, sigGo, in{})
				g.mu.Lock()
				g.l("== signal %s %s %v", f, x.ID, err)
				g.mu.Unlock()
			}
		}
	}
	g.r.idle(g.r.eng)
}

func oneLife(t *testing.T, seed int64) *life {
	r := newFakeRig(t)
	g := &life{r: r, rnd: rand.New(rand.NewSource(seed)), ans: map[string]string{}, alone: map[workflow.RunID]bool{}}
	c := &g.conf
	c.leaf, c.leafOpt, c.leafWait = g.n(3), g.n(4), g.n(2)
	c.own, c.ownOpt, c.ownWait = g.n(3), g.n(4), g.n(2)
	c.void, c.voidOpt, c.payOpt, c.months = g.n(3), g.n(4), g.n(4), g.n(4)/3
	c.top, c.tries, c.items = g.n(2), 1+g.n(2), g.n(3)/2
	fs := g.flows()
	r.worker(r.eng, fs)
	h, err := fs[3+c.top].(workflow.Flow[in, out]).Start(r.ctx, r.eng, in{ID: "o"})
	if err != nil {
		t.Fatal(err)
	}
	g.order = h.Ref()
	for step := 0; step < 14 && g.fault == "" && !g.over; step++ {
		r.idle(r.eng)
		v, err := history.Read(r.ctx, r.eng.Backend(), g.order)
		if err != nil {
			t.Fatal(err)
		}
		g.mu.Lock()
		g.l("-- step %d: order a%d %s %v", step, v.Attempt, v.Status, v.Err)
		g.mu.Unlock()
		switch {
		case v.Status == journal.RunWaiting && g.n(3) > 0:
			if g.n(2) == 0 {
				g.poke()
			} else {
				r.advance(2 * time.Minute)
				g.mu.Lock()
				g.l("== two minutes pass")
				g.mu.Unlock()
			}
			continue
		case v.Status == journal.RunChanged:
			if !strings.Contains(v.Err.Code, journal.CodeUnsettled) {
				g.mu.Lock()
				g.bad("changed", "%+v", v.Err)
				g.mu.Unlock()
				break
			}
			g.follow(g.order.ID, v.Err.Msg)
			continue
		}
		points := []string{journal.FromStart}
		for _, x := range v.Records {
			if x.RunsOrWaits() {
				points = append(points, x.Key)
			}
		}
		if g.n(3) == 0 {
			g.poke()
		}
		if g.n(5) == 0 { // an act on one run below alone
			f := []string{"lf-pay", "lf-order", "lf-back", "lf-leaf"}[g.n(4)]
			if xs := r.runsOf(f); len(xs) > 0 {
				x := xs[g.n(len(xs))]
				if x.ID != g.order.ID {
					if g.n(2) == 0 {
						err := r.eng.Cancel(r.ctx, workflow.RunRef{Flow: f, ID: x.ID})
						g.mu.Lock()
						g.l("== cancel %s %s alone: %v", f, x.ID, err)
						g.mu.Unlock()
					} else if err := g.reset(x.ID, journal.ResetRequest{From: journal.FromStart}); err != nil && strings.Contains(err.Error(), "NextKey(") {
						g.follow(x.ID, err.Error())
					}
					r.idle(r.eng)
					continue
				}
			}
		}
		held := g.n(2) == 0
		tgt := backend.PauseTarget{Flow: []string{"lf-order", "lf-top", "lf-pay"}[g.n(3)]}
		if held {
			_ = r.eng.Pause(r.ctx, tgt)
		}
		req := journal.ResetRequest{From: points[g.n(len(points))], KeepDone: g.n(4) == 0}
		if err := g.reset(g.order.ID, req); err != nil {
			if errors.Is(err, workflow.ErrMisuse) {
				g.follow(g.order.ID, err.Error())
			}
		}
		if held {
			g.poke()
			if g.n(3) == 0 {
				r.advance(2 * time.Minute)
			}
			_ = r.eng.Unpause(r.ctx, tgt)
		}
	}
	return g
}

func TestRandomOrdersOnTheEngine(t *testing.T) {
	from, n := int64(1), int64(300)
	if s := os.Getenv("ORDER_LIVES"); s != "" {
		_, _ = fmt.Sscanf(s, "%d+%d", &from, &n)
	}
	best := map[string]string{}
	count := map[string]int{}
	size, over := map[string]int{}, 0
	for seed := from; seed < from+n; seed++ {
		ok := t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) {
			g := oneLife(t, seed)
			g.r.idle(g.r.eng)
			g.mu.Lock()
			defer g.mu.Unlock()
			if g.over {
				over++
			}
			if g.fault != "" {
				count[g.kind]++
				if size[g.kind] == 0 || len(g.log) < size[g.kind] {
					size[g.kind], best[g.kind] = len(g.log), fmt.Sprintf("seed %d %+v\n%s", seed, g.conf, strings.Join(g.log, "\n"))
				}
			}
		})
		if !ok {
			break
		}
	}
	if t.Logf("%d of %d orders went no further", over, n); over == 0 && n >= 100 {
		t.Error("no order was ever refused over a compensation")
	}
	for k, b := range best {
		t.Errorf("%s: %d times, shortest:\n%s", k, count[k], b)
	}
}

type keyedFn struct {
	name string
	fn   func(ctx context.Context, v in) (out, error)
}

func (k keyedFn) Name() string                               { return k.name }
func (k keyedFn) Keyed() bool                                { return true }
func (k keyedFn) Run(ctx context.Context, v in) (out, error) { return k.fn(ctx, v) }

func ro(ctx workflow.Ctx, id string, fn func() error) error {
	_, err := workflow.Run(ctx, id, func(context.Context) (out, error) { return out{}, fn() }, workflow.ReadOnly())
	return err
}

var errC = workflow.Permanent(errors.New("no courier"))
