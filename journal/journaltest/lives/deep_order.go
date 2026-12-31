package lives

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// deepLife is a random life of an order over three levels: the payment child has a
// saga of its own, may continue as new and may spawn; a child that charges or
// gives money back may do so in the body of a second generation; the operator may
// keep done children and change the cart. Where the order goes no further he knows
// only what the refusal lists: he gives back what stands by it, and makes a new
// order, which charges the same labels again.
type deepLife struct {
	t     testing.TB
	r     *rand.Rand
	st    journal.InlineStore
	log   []string
	bad   map[string]string
	n     map[string]int
	seed  int64
	dead  bool
	nets  map[string]string // the answer a key has for good
	first workflow.RunID    // the order it began with
	order workflow.RunID    // the order in hand
	made  int               // how many there were
	paid  []*deepSend
	run   workflow.RunID // the payment that runs
	try   int
	asked error            // what the order stopped with, when the write asked
	about []workflow.RunID // the runs the question in hand names
	conf  struct{ months, saga, void, shape, inSaga, job, late int }
}

type deepSend struct {
	key, label   string
	run, leaf    workflow.RunID
	try, leafTry int
	acted, back  bool
	by           map[string]string // each compensation that gave it back: the key it did so under
}

func (g *deepLife) l(s string, a ...any) { g.log = append(g.log, fmt.Sprintf(s, a...)) }
func (g *deepLife) fault(kind, s string, a ...any) {
	g.n[kind]++
	if was, ok := g.bad[kind]; !ok || strings.Count(was, "\n") > len(g.log)+3 {
		g.bad[kind] = fmt.Sprintf("seed %d %+v\n%s\n%s", g.seed, g.conf, fmt.Sprintf(s, a...), strings.Join(g.log, "\n"))
	}
	g.dead = true
}

func (g *deepLife) card(key, label string, leaf workflow.RunID, leafTry int) (string, error) {
	s := &deepSend{key: key, label: label, run: g.run, try: g.try, leaf: leaf, leafTry: leafTry, by: map[string]string{}}
	if a, ok := g.nets[key]; ok {
		g.paid = append(g.paid, s)
		g.l("  card %s: stored %s", label, a)
		if a == "no" {
			return "", errNo
		}
		return label, nil
	}
	x := g.r.Intn(8)
	if x == 0 {
		g.nets[key] = "no"
		g.l("  card %s: no", label)
		return "", errNo
	}
	g.paid = append(g.paid, s)
	if x == 1 {
		g.l("  card %s: lost, not charged", label)
		return "", errLost
	}
	for _, o := range g.paid {
		if o.acted && !o.back && o.label == label {
			g.fault("charged twice", "%s charged under %s while the charge under %s stands", label, key, o.key)
		}
	}
	s.acted, g.nets[key] = true, "ok"
	g.l("  card %s: charged in %s a%d", label, g.run, g.try)
	if x == 2 {
		g.l("  (reply lost)")
		return "", errLost
	}
	return label, nil
}

// at are the charges made (or answered from the store) for these sends.
func (g *deepLife) at(of func(*deepSend) bool) (out []*deepSend) {
	for _, s := range g.paid {
		if !of(s) {
			continue
		}
		for _, o := range g.paid {
			if o.acted && o.key == s.key && !slices.Contains(out, o) {
				out = append(out, o)
			}
		}
	}
	return out
}

func (g *deepLife) refund(key, by string, kid workflow.RunID) error {
	of := g.ofKid(kid)
	open := slices.ContainsFunc(of, func(s *deepSend) bool { return !s.back })
	if g.nets[key] == "ok" {
		g.l("  %s: stored answer, open %v", by, open)
		if open {
			g.fault("refund never sent", "%s answered from the store and a charge stands", by)
		}
		return nil
	}
	x := g.r.Intn(8)
	switch x {
	case 0:
		g.l("  %s: no", by)
		return errNo
	case 1:
		g.l("  %s: lost, not refunded", by)
		return errLost
	}
	for _, s := range of {
		if was := s.by[by]; was != "" && was != key {
			g.fault("refunded twice", "%s gives %s back under %s, and did under %s", by, s.label, key, was)
		}
		s.back, s.by[by] = true, key
	}
	g.nets[key] = "ok"
	if x == 2 {
		g.l("  %s: refunded, reply lost", by)
		return errLost
	}
	g.l("  %s: refunded", by)
	return nil
}

func (g *deepLife) chance(ctx workflow.Ctx, id string, n int) error {
	_, err := workflow.Run(ctx, id, func(context.Context) (string, error) {
		if n > 0 && g.r.Intn(n) == 0 {
			g.l("  %s fails", id)
			return "", workflow.Permanent(errors.New(id))
		}
		return "", nil
	}, workflow.ReadOnly())
	return err
}

// late is a flow that reads something, which may answer otherwise the next time,
// continues as new with it, and does its work in the body of that generation: the
// key of the work goes with what was read.
func (g *deepLife) late(name string, work func(ctx workflow.Ctx, in string) (string, error)) workflow.Flow[string, string] {
	var self workflow.Flow[string, string]
	self = workflow.Define(name, func(ctx workflow.Ctx, in string) (string, error) {
		if workflow.Info(ctx).Generation > 1 {
			return work(ctx, in)
		}
		read, err := workflow.Run(ctx, "read", func(context.Context) (string, error) { return strconv.Itoa(g.r.Intn(4)), nil }, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
		return "", self.ContinueAsNew(ctx, in+"/"+read)
	})
	return self
}

// lateRefund is a compensating child that gives back late what kid charged.
func (g *deepLife) lateRefund(by string, kid func() workflow.RunID) workflow.Flow[string, string] {
	return g.late(by+"late", func(ctx workflow.Ctx, _ string) (string, error) {
		err := g.refund(callKey(ctx), by, kid())
		if errors.Is(err, errLost) {
			g.n["~a late refund got no answer"]++
		}
		return "", err
	})
}

func (g *deepLife) payNow() (workflow.RunID, int) {
	v, _ := g.st.View(bg, g.order)
	for _, l := range slices.Backward(linked(v, "pay#0")) {
		if l.Record == "pay#0" {
			c, _ := g.st.View(bg, l.Run)
			return l.Run, c.Attempt
		}
	}
	return "", 0
}

// linked are the children of a run's current generation: when a reset sent the
// call to history, those of the newest attempt that made it.
func linked(v journal.View, call string) []journal.ChildLink {
	of := func(kids []journal.ChildLink) bool {
		return slices.ContainsFunc(kids, func(l journal.ChildLink) bool { return l.Record == call })
	}
	if of(v.Children) {
		return v.Children
	}
	for _, p := range slices.Backward(v.Past) {
		if p.Instance == v.Instance && of(p.Children) {
			return p.Children
		}
	}
	return v.Children
}

// ofKid are the charges of the last attempt of a run and of what it called.
func (g *deepLife) ofKid(run workflow.RunID) []*deepSend {
	v, err := g.st.View(bg, run)
	if err != nil {
		return nil
	}
	out := g.at(func(s *deepSend) bool { return s.leaf == run && s.leafTry == v.Attempt })
	kids := slices.Clone(v.Children)
	for _, p := range v.Past {
		if p.Continued {
			kids = append(kids, p.Children...)
		}
	}
	for _, k := range kids {
		for _, s := range g.ofKid(k.Run) {
			if !slices.Contains(out, s) {
				out = append(out, s)
			}
		}
	}
	return out
}

// kid is the run a call of run started.
func (g *deepLife) kid(run workflow.RunID, call string) workflow.RunID {
	v, _ := g.st.View(bg, run)
	for _, l := range slices.Backward(v.Children) {
		if l.Record == call {
			return l.Run
		}
	}
	return ""
}

func (g *deepLife) ofPay() []*deepSend { run, _ := g.payNow(); return g.ofKid(run) }

func (g *deepLife) flow() workflow.Flow[string, string] {
	charge := workflow.Define("charge", func(ctx workflow.Ctx, v string) (string, error) {
		price, err := workflow.Run(ctx, "quote", func(context.Context) (string, error) { return strconv.Itoa(90 + 10*g.r.Intn(2)), nil }, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
		leaf := workflow.Info(ctx).Ref.ID
		lv, _ := g.st.View(bg, leaf)
		card := provider{true, func(c context.Context, in string) (string, error) { return g.card(callKey(c), in, leaf, lv.Attempt) }}
		got, err := workflow.Do(ctx, "card", card, v+"/"+price)
		ref, _ := workflow.LastCall(ctx)
		if err == nil {
			err = g.chance(ctx, "label", 4)
			if err != nil && g.conf.inSaga == 0 {
				own := provider{true, func(c context.Context, in string) (string, error) {
					return "", g.refund(callKey(c), "own", leaf)
				}}
				_, _ = workflow.Do(workflow.Compensating(ctx, ref), "own", own, v)
			}
		}
		return got, err
	})
	switch g.conf.job {
	case 1:
		charge = workflow.Define("chargejob", func(ctx workflow.Ctx, v string) (string, error) {
			leaf := workflow.Info(ctx).Ref.ID
			lv, _ := g.st.View(bg, leaf)
			return g.card(callKey(ctx), v+"/job", leaf, lv.Attempt)
		})
	case 3:
		charge = g.late("chargelate", func(ctx workflow.Ctx, v string) (string, error) {
			leaf := workflow.Info(ctx).Ref.ID
			lv, _ := g.st.View(bg, leaf)
			return g.card(callKey(ctx), v, leaf, lv.Attempt)
		})
	}
	back := func(kid workflow.RunID) provider {
		return provider{true, func(c context.Context, in string) (string, error) { return "", g.refund(callKey(c), "back", kid) }}
	}
	var backOf workflow.RunID
	backFlow := workflow.Define("backflow", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "back", back(backOf), in)
	})
	if g.conf.late == 1 {
		backFlow = g.lateRefund("back", func() workflow.RunID { return backOf })
	}
	var self workflow.Flow[string, string]
	pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
		run := workflow.Info(ctx).Ref.ID
		pv, _ := g.st.View(bg, run)
		try := pv.Attempt
		g.run, g.try = run, try
		cart, month, _ := strings.Cut(v, "/")
		if err := g.chance(ctx, "check", 8); err != nil {
			return "", err
		}
		items := []string{v}
		if g.conf.shape == 2 {
			items = []string{v + "x", v + "y"}
		}
		var got []string
		if g.conf.shape == 3 {
			sp, err := workflow.Spawn(ctx, "charges", charge, []string{v + "x", v + "y"})
			if err != nil {
				return "", err
			}
			res, err := workflow.Wait(ctx, "all", sp.Done())
			if err != nil {
				return "", err
			}
			if res.Failed > 0 {
				return "", errors.New("some failed")
			}
			items = nil
			for _, l := range g.ofKid(run) {
				if strings.HasPrefix(l.label, v) && !l.back {
					got = append(got, l.label)
				}
			}
		}
		for _, it := range items {
			o, err := workflow.Call(ctx, "charge", charge, it)
			ref, _ := workflow.LastCall(ctx)
			if err == nil {
				err = g.chance(ctx, "stock"+it[len(it)-1:], 4)
			}
			if err == nil {
				got = append(got, o)
				continue
			}
			if g.conf.saga > 0 {
				c := workflow.Compensating(ctx, ref)
				k := g.kid(run, ref.Key())
				backOf = k
				if g.conf.saga == 1 {
					_, _ = workflow.Do(c, "back", back(k), it)
				} else {
					_, _ = workflow.Call(c, "back", backFlow, it)
				}
			}
			if g.conf.shape == 1 { // it goes on without this one
				continue
			}
			return "", err
		}
		if n, _ := strconv.Atoi(month); n < g.conf.months {
			return "", self.ContinueAsNew(ctx, cart+"/"+strconv.Itoa(n+1))
		}
		return strings.Join(got, ","), g.chance(ctx, "report", 5)
	})
	self = pay
	voidFlow := workflow.Define("voidflow", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "void", provider{true, func(c context.Context, in string) (string, error) {
			return "", g.refund(callKey(c), "void", func() workflow.RunID { r, _ := g.payNow(); return r }())
		}}, in)
	})
	if g.conf.late == 1 {
		voidFlow = g.lateRefund("void", func() workflow.RunID { r, _ := g.payNow(); return r })
	}
	return workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		cart, err := workflow.Run(ctx, "cart", func(context.Context) (string, error) {
			if g.r.Intn(4) == 0 {
				return "B", nil
			}
			return "A", nil
		}, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
		got, err := workflow.Call(ctx, "pay", pay, cart+"/1")
		ref, _ := workflow.LastCall(ctx)
		if err != nil && g.conf.void < 3 {
			return "", err
		}
		if err == nil {
			err = g.chance(ctx, "courier", 2)
		}
		if err != nil {
			c := workflow.Compensating(ctx, ref)
			switch g.conf.void {
			case 0:
			case 1, 3:
				_, _ = workflow.Do(c, "void", provider{true, func(c context.Context, in string) (string, error) {
					return "", g.refund(callKey(c), "void", func() workflow.RunID { r, _ := g.payNow(); return r }())
				}}, cart)
			default:
				_, _ = workflow.Call(c, "void", voidFlow, cart)
			}
			return "", err
		}
		for _, label := range strings.Split(got, ",") {
			if label == "" {
				continue
			}
			ss := g.ofPay()
			if !slices.ContainsFunc(ss, func(s *deepSend) bool { return s.label == label && !s.back }) {
				g.fault("shipped unpaid", "shipped %s, given back", label)
			}
		}
		g.l("  shipped %s", got)
		return got, g.chance(ctx, "close", 2)
	})
}

func (g *deepLife) read(id workflow.RunID) (journal.View, error) { return g.st.View(bg, id) }

func (g *deepLife) reset(req journal.ResetRequest) error {
	b, err := g.st.Begin(bg, journal.BeginRequest{Run: g.order, Operator: true, Now: time.Now()})
	if err != nil {
		return err
	}
	req.Now, req.Inline = time.Now(), true
	v, _ := g.st.View(bg, g.order)
	plan, perr := journal.PlanReset(v, req, g.read)
	req.Seen = plan.Mark
	if _, err = g.st.Reset(bg, g.order, b.Lease, req); err != nil {
		_, _ = g.st.Settle(bg, b.Lease, journal.Settlement{Run: g.order, Abandon: true, Now: time.Now()})
	}
	if fmt.Sprint(perr) != fmt.Sprint(err) {
		g.fault("plan differs", "plan %v, reset %v", perr, err)
	}
	g.l("== reset from %s next %q keepdone %v: %v", req.From, req.NextKey, req.KeepDone, err)
	return err
}

var asksOf = regexp.MustCompile(`\((r_\w+)\)`)

// leads reports whether a run, or one below it, is one the question names.
func (g *deepLife) leads(run workflow.RunID) bool {
	if slices.Contains(g.about, run) {
		return true
	}
	v, err := g.st.View(bg, run)
	if err != nil {
		return false
	}
	kids := slices.Clone(v.Children)
	for _, p := range v.Past {
		kids = append(kids, p.Children...)
	}
	return slices.ContainsFunc(kids, func(l journal.ChildLink) bool { return g.leads(l.Run) })
}

// asksAbout are the payments the question in hand is about.
func (g *deepLife) asksAbout() []workflow.RunID {
	v, _ := g.st.View(bg, g.order)
	kids := slices.Clone(v.Children)
	for _, p := range v.Past {
		kids = append(kids, p.Children...)
	}
	var out []workflow.RunID
	for _, l := range slices.Backward(kids) {
		if l.Record == "pay#0" && !slices.Contains(out, l.Run) && g.leads(l.Run) {
			out = append(out, l.Run)
		}
	}
	return out
}

// answer does what a question says, word for word: a person gives back what
// stands of the payments it is about, and they are made again.
func (g *deepLife) answer(was journal.ResetRequest, asked error) journal.ResetRequest {
	g.about = nil
	for _, m := range asksOf.FindAllStringSubmatch(asked.Error(), -1) {
		g.about = append(g.about, workflow.RunID(m[1]))
	}
	defer func() { g.about = nil }()
	made := wayOn(g.t, asked)
	if slices.ContainsFunc(made.NextKey, func(k string) bool { return strings.HasPrefix(k, "pay#") && !slices.Contains(was.NextKey, k) }) {
		pays := map[workflow.RunID]bool{}
		for _, run := range g.asksAbout() {
			pays[run] = true
		}
		if len(pays) == 0 {
			pay, _ := g.payNow()
			pays[pay] = true
		}
		for _, s := range g.paid {
			if s.acted && !s.back && pays[s.run] {
				s.back = true
			}
		}
		g.l("(a person gives back what stands)")
	}
	return made
}

// newOrder gives the order up. What the refusal lists as standing, or perhaps,
// is given back by hand; a charge it forgot is made twice by the next order.
func (g *deepLife) newOrder(no *journal.ForwardError) {
	for _, e := range no.Effects {
		of := g.at(func(s *deepSend) bool { return s.leaf == e.Run && s.leafTry == e.Attempt })
		if e.State == journal.EffectGivenBack {
			if slices.ContainsFunc(of, func(s *deepSend) bool { return !s.back }) {
				g.fault("list", "it says %s, and the charge stands: %v", e, no)
			}
			continue
		}
		for _, s := range of {
			s.back = true
		}
	}
	g.made++
	g.order = workflow.RunID(fmt.Sprint(g.first, "-", g.made))
	g.n["~new order"]++
	g.l("(by the list, a person gives back what stands, and makes order %s)", g.order)
}

// onward does what a refusal over a refund says: one of its resets, which must
// work, or a new order.
func (g *deepLife) onward(no *journal.ForwardError) bool {
	for _, w := range no.Ways {
		if w.Reset == nil || g.r.Intn(2) == 0 {
			continue
		}
		if err := g.reset(*w.Reset); err != nil {
			g.fault("way on", "%q is refused: %v", w, err)
			return false
		}
		g.n["~by its way on"]++
		return true
	}
	g.newOrder(no)
	return true
}

func (g *deepLife) operate() bool {
	var no *journal.ForwardError
	if errors.As(g.asked, &no) {
		return g.onward(no)
	}
	v, err := g.st.View(bg, g.order)
	if err != nil {
		g.fault("view", "%v", err)
		return false
	}
	var from []string
	for _, r := range v.Records {
		if r.RunsOrWaits() {
			from = append(from, r.Key)
		}
	}
	req := journal.ResetRequest{From: journal.FromBody}
	if len(from) > 0 {
		req.From = from[g.r.Intn(len(from))]
		req.KeepDone = g.r.Intn(3) == 0
	}
	if g.asked != nil {
		req = g.answer(journal.ResetRequest{}, g.asked)
	}
	for range 14 {
		err := g.reset(req)
		if err == nil {
			return true
		}
		if errors.As(err, &no) {
			return g.onward(no)
		}
		if errors.Is(err, workflow.ErrRunEnded) {
			return false
		}
		if !firstOffer.MatchString(err.Error()) {
			g.fault("refused", "%v", err)
			return false
		}
		g.n["~asked"]++
		was := req
		req = g.answer(was, err)
		req.KeepDone = was.KeepDone
	}
	g.fault("no way on", "after 14 answers")
	return false
}

// otherCart reports whether the order's cart changed in its last two attempts
// that had one: then the plan could not know which child the call asks for.
func (g *deepLife) otherCart() bool {
	v, _ := g.st.View(bg, g.order)
	cart, seen := "", map[string]bool{}
	for _, s := range append(slices.Clone(v.Past), journal.Stretch{Records: v.Records}) {
		for _, r := range s.Records {
			if r.Key == "cart#0" && r.Status == journal.StatusDone {
				cart = string(r.Output)
				seen[cart] = true
			}
		}
	}
	return len(seen) > 1
}

// live runs the order, and those made in its place, and operates on them.
func (g *deepLife) live() {
	g.conf.months, g.conf.saga, g.conf.void = 1+g.r.Intn(3), g.r.Intn(3), g.r.Intn(5)
	g.conf.shape, g.conf.inSaga, g.conf.job = g.r.Intn(4), g.r.Intn(2), g.r.Intn(4)
	g.conf.late = g.r.Intn(2)
	fl := g.flow()
	for range 10 {
		_, err := workflow.RunInline(bg, fl, "x", workflow.Store(g.st), workflow.RunIDOf(g.order))
		g.l("order ends: %v", err)
		g.asked = nil
		if errors.Is(err, journal.ErrUnsettled) {
			g.n["~stopped"]++
			var no *journal.ForwardError
			if g.asked = err; !errors.As(err, &no) && !g.otherCart() {
				g.fault("the plan did not ask", "%v", err)
			}
		} else if errors.Is(err, workflow.ErrChanged) {
			g.fault("changed", "%v", err)
		}
		if g.dead || !g.operate() || g.dead {
			return
		}
		g.asked = nil
		if v, err := g.st.View(bg, g.order); err != nil || v.Run == "" { // a new order, which did not begin
			continue
		}
		if g.r.Intn(4) == 0 && (!g.operate() || g.dead) {
			return
		}
	}
}
