package enginetest_test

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

// This is the root package's threelives_test.go over a SQL store: the same model,
// each life compared with the same one on a memory journal (compareLives).

// gen is a random life of an order over three levels: the payment child has a
// saga of its own, may continue as new and may spawn; the operator may keep done
// children, change the cart, and say that a customer paid by phone.
type gen struct {
	t     *testing.T
	r     *rand.Rand
	st    journal.InlineStore
	id    workflow.RunID // the order's
	log   []string
	bad   map[string]string
	n     map[string]int
	seed  int64
	dead  bool
	nets  map[string]string // the answer a key has for good
	done  map[string]bool   // refunds the provider made
	paid  []*gsend
	run   workflow.RunID // the payment that runs
	try   int
	asked error            // what the order stopped with, when the write asked
	about []workflow.RunID // the runs the question in hand names
	conf  struct{ months, saga, void, shape, inSaga, job int }
}

type gsend struct {
	key, label, by string
	run, leaf      workflow.RunID
	try, leafTry   int
	acted, back    bool
}

func (g *gen) l(s string, a ...any) { g.log = append(g.log, fmt.Sprintf(s, a...)) }
func (g *gen) fault(kind, s string, a ...any) {
	g.n[kind]++
	if was, ok := g.bad[kind]; !ok || strings.Count(was, "\n") > len(g.log)+3 {
		g.bad[kind] = fmt.Sprintf("seed %d %+v\n%s\n%s", g.seed, g.conf, fmt.Sprintf(s, a...), strings.Join(g.log, "\n"))
	}
	g.dead = true
}

func (g *gen) card(key, label string, leaf workflow.RunID, leafTry int) (string, error) {
	s := &gsend{key: key, label: label, run: g.run, try: g.try, leaf: leaf, leafTry: leafTry}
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
func (g *gen) at(of func(*gsend) bool) (out []*gsend) {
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

func (g *gen) refund(key, by string, kid workflow.RunID) error {
	of := g.ofKid(kid)
	open := slices.ContainsFunc(of, func(s *gsend) bool { return !s.back })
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
		if !s.back {
			s.back, s.by = true, by
		}
	}
	g.nets[key] = "ok"
	g.done[g.scope(by, kid)] = true
	if x == 2 {
		g.l("  %s: refunded, reply lost", by)
		return errLost
	}
	g.l("  %s: refunded", by)
	return nil
}

func (g *gen) chance(ctx workflow.Ctx, id string, n int) error {
	_, err := workflow.Run(ctx, id, func(context.Context) (string, error) {
		if n > 0 && g.r.Intn(n) == 0 {
			g.l("  %s fails", id)
			return "", workflow.Permanent(errors.New(id))
		}
		return "", nil
	}, workflow.ReadOnly())
	return err
}

func (g *gen) payNow() (workflow.RunID, int) {
	v, _ := g.st.View(context.Background(), g.id)
	for _, l := range slices.Backward(linked(v, "pay#0")) {
		if l.Record == "pay#0" {
			c, _ := g.st.View(context.Background(), l.Run)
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
func (g *gen) ofKid(run workflow.RunID) []*gsend {
	v, err := g.st.View(context.Background(), run)
	if err != nil {
		return nil
	}
	out := g.at(func(s *gsend) bool { return s.leaf == run && s.leafTry == v.Attempt })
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
func (g *gen) kid(run workflow.RunID, call string) workflow.RunID {
	v, _ := g.st.View(context.Background(), run)
	for _, l := range slices.Backward(v.Children) {
		if l.Record == call {
			return l.Run
		}
	}
	return ""
}

func (g *gen) scope(by string, run workflow.RunID) string {
	v, _ := g.st.View(context.Background(), run)
	return fmt.Sprint(by, " ", run, " ", v.Attempt)
}

func (g *gen) ofPay() []*gsend { run, _ := g.payNow(); return g.ofKid(run) }

func (g *gen) flow() workflow.Flow[string, string] {
	charge := workflow.Define("charge", func(ctx workflow.Ctx, v string) (string, error) {
		price, err := workflow.Run(ctx, "quote", func(context.Context) (string, error) { return strconv.Itoa(90 + 10*g.r.Intn(2)), nil }, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
		leaf := workflow.Info(ctx).Ref.ID
		lv, _ := g.st.View(context.Background(), leaf)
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
	if g.conf.job == 1 {
		charge = workflow.Define("chargejob", func(ctx workflow.Ctx, v string) (string, error) {
			leaf := workflow.Info(ctx).Ref.ID
			lv, _ := g.st.View(context.Background(), leaf)
			return g.card(callKey(ctx), v+"/job", leaf, lv.Attempt)
		})
	}
	back := func(kid workflow.RunID) provider {
		return provider{true, func(c context.Context, in string) (string, error) { return "", g.refund(callKey(c), "back", kid) }}
	}
	var backOf workflow.RunID
	backFlow := workflow.Define("backflow", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "back", back(backOf), in)
	})
	var self workflow.Flow[string, string]
	pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
		run := workflow.Info(ctx).Ref.ID
		pv, _ := g.st.View(context.Background(), run)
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
			if g.r.Intn(1) == 0 && g.conf.shape == 1 { // it goes on without this one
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
			if !slices.ContainsFunc(ss, func(s *gsend) bool { return s.label == label && !s.back }) {
				g.fault("shipped unpaid", "shipped %s, given back", label)
			}
		}
		g.l("  shipped %s", got)
		return got, g.chance(ctx, "close", 2)
	})
}

func (g *gen) read(id workflow.RunID) (journal.View, error) {
	return g.st.View(context.Background(), id)
}

func (g *gen) reset(req journal.ResetRequest) error {
	b, err := g.st.Begin(context.Background(), journal.BeginRequest{Run: g.id, Operator: true, Now: time.Now()})
	if err != nil {
		return err
	}
	req.Now, req.Inline = time.Now(), true
	v, _ := g.st.View(context.Background(), g.id)
	p, perr := journal.PlanReset(v, req, g.read)
	if _, err = g.st.Reset(context.Background(), g.id, b.Lease, req); err != nil {
		_, _ = g.st.Settle(context.Background(), b.Lease, journal.Settlement{Run: g.id, Abandon: true, Now: time.Now()})
	}
	if fmt.Sprint(perr) != fmt.Sprint(err) {
		g.fault("plan differs", "plan %v, reset %v", perr, err)
	}
	g.l("== reset from %s next %q keep %q keepdone %v (unsafe %v): %v", req.From, req.NextKey, req.KeepCompensated, req.KeepDone, p.Unsafe, err)
	return err
}

func up(v journal.View) workflow.RunID { return v.Run }

func matchesItem(l journal.ChildLink, item string) bool {
	hash, k, _ := strings.Cut(item, "#")
	h, n, _ := strings.Cut(l.Identity[strings.LastIndex(l.Identity, "/")+1:], "#")
	return strings.HasPrefix(h, hash) && k == n
}

// named is what a KeepCompensated name is about: who refunds it, and the run.
func (g *gen) named(name string) (by string, run workflow.RunID) {
	run = g.id
	gn := 0
	var spawn []journal.ChildLink
	segs := strings.Split(name, "/")
	for _, s := range segs {
		v, err := g.st.View(context.Background(), run)
		if err != nil {
			return "", ""
		}
		if n, err := strconv.Atoi(strings.TrimPrefix(s, "g")); err == nil && !strings.Contains(s, "#") {
			gn = n
			continue
		}
		if strings.HasPrefix(s, "card#") {
			return "own", run
		}
		kids := linked(v, s)
		if gn > 0 && gn != v.Generation {
			for _, p := range v.Past {
				if p.Continued && p.Generation == gn {
					kids = p.Children
				}
			}
		}
		gn = 0
		if spawn != nil {
			kids = spawn
		}
		by = map[bool]string{true: "void", false: "back"}[strings.HasPrefix(s, "pay#")]
		run = ""
		if strings.HasPrefix(s, "charges#") {
			run, spawn = up(v), kids
			continue
		}
		for _, k := range slices.Backward(kids) {
			if k.Record == s || spawn != nil && matchesItem(k, s) {
				run = k.Run
				break
			}
		}
		if about := g.asksAbout(); by == "void" && len(about) > 0 { // the question says which cart's payment
			run = about[0]
		}
		spawn = nil
		if run == "" { // the call was moved: its run is the call's newest
			return "", ""
		}
	}
	return by, run
}

var asksOf = regexp.MustCompile(`\((r_\w+)\)`)

// leads reports whether a run, or one below it, is one the question names.
func (g *gen) leads(run workflow.RunID) bool {
	if slices.Contains(g.about, run) {
		return true
	}
	v, err := g.st.View(context.Background(), run)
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
func (g *gen) asksAbout() []workflow.RunID {
	v, _ := g.st.View(context.Background(), g.id)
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

// answer does what a question says, word for word: the last request keeps what
// was not undone, the first one makes it all again.
func (g *gen) answer(was journal.ResetRequest, asked error) journal.ResetRequest {
	g.about = nil
	for _, m := range asksOf.FindAllStringSubmatch(asked.Error(), -1) {
		g.about = append(g.about, workflow.RunID(m[1]))
	}
	defer func() { g.about = nil }()
	first, last, two := strings.Cut(asked.Error(), ", or with ")
	made := wayOn(g.t, errors.New(first))
	if two {
		stood := wayOn(g.t, fmt.Errorf("reset from %s with %s", made.From, last))
		if !slices.ContainsFunc(stood.KeepCompensated, func(k string) bool {
			by, run := g.named(k)
			return !slices.Contains(was.KeepCompensated, k) && g.done[g.scope(by, run)]
		}) {
			g.n["~kept"]++
			return stood
		}
	}
	if slices.ContainsFunc(made.NextKey, func(k string) bool { return strings.HasPrefix(k, "pay#") && !slices.Contains(was.NextKey, k) }) {
		pays := map[workflow.RunID]bool{} // everything of them is made again: a person gives back what stands
		for _, run := range g.asksAbout() {
			pays[run] = true
		}
		if len(pays) == 0 {
			pay, _ := g.payNow()
			pays[pay] = true
		}
		for _, s := range g.paid {
			if s.acted && !s.back && pays[s.run] {
				s.back, s.by = true, "hand"
			}
		}
		g.l("(a person gives back what stands)")
	}
	return made
}

var useless = regexp.MustCompile(`KeepCompensated names "([^"]+)", which no compensation`)

func (g *gen) operate() bool {
	v, err := g.st.View(context.Background(), g.id)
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
	var phone map[string][]*gsend
	phoned := ""
	all := journal.ResetRequest{From: journal.FromStart}
	if req.From == journal.FromBody {
		all.From = req.From
	}
	_, open := journal.PlanReset(v, all, g.read)
	if g.asked == nil && g.r.Intn(3) == 0 && !strings.Contains(fmt.Sprint(open), "nobody knows") { // the customer paid something again by phone
		q := req
		q.KeepCompensated = []string{"nothing#0"}
		_, err := journal.PlanReset(v, q, g.read)
		if _, names, ok := strings.Cut(fmt.Sprint(err), "it can name "); ok {
			ns := strings.Split(names, ", ")
			name := ns[g.r.Intn(len(ns))]
			by, run := g.named(name)
			var again []*gsend
			for _, s := range g.ofKid(run) {
				if s.back && strings.HasPrefix(s.by, by) {
					again = append(again, s)
				}
			}
			q := req // one name that answers for two waits for a rule of its own (2c)
			q.KeepCompensated = []string{name}
			q.KeepDone = false // a later reset meets what a kept child holds
			if g.inner(q) || req.KeepDone && strings.Contains(name, "/") {
				again = nil
			}
			if len(again) > 0 {
				phone = map[string][]*gsend{name: again}
				req.KeepCompensated = []string{name}
				for _, s := range again {
					s.back = false
				}
				sc := g.scope(by, run)
				delete(g.done, sc)
				phoned = sc
				g.l("the customer pays %s by phone", name)
			}
		}
	}
	unphone := func(all bool) {
		for n, ss := range phone {
			if all || !slices.Contains(req.KeepCompensated, n) {
				for _, s := range ss {
					s.back = true
				}
				g.done[phoned] = true
				g.l("(gets %s back)", n)
				delete(phone, n)
			}
		}
	}
	for range 14 {
		err := g.reset(req)
		if err == nil {
			if len(phone) > 0 {
				g.n["~phone"]++
			}
			return true
		}
		if errors.Is(err, workflow.ErrRunEnded) {
			return false
		}
		if m := useless.FindStringSubmatch(err.Error()); m != nil {
			req.KeepCompensated = slices.DeleteFunc(slices.Clone(req.KeepCompensated), func(k string) bool { return k == m[1] })
			if len(req.KeepCompensated) == 0 {
				req.KeepCompensated = nil
			}
			unphone(false)
			continue
		}
		if !firstOffer.MatchString(err.Error()) {
			g.fault("refused", "%v", err)
			return false
		}
		g.n["~asked"]++
		was := req
		req = g.answer(was, err)
		req.KeepDone = was.KeepDone
		unphone(false)
	}
	g.fault("no way on", "after 14 answers")
	return false
}

func (g *gen) inner(req journal.ResetRequest) bool {
	v, _ := g.st.View(context.Background(), g.id)
	p, _ := journal.PlanReset(v, req, g.read)
	for name := range p.Unsafe {
		if by, run := g.named(name); g.done[g.scope(by, run)] && !slices.Contains(req.KeepCompensated, name) {
			return true
		}
	}
	return false
}

// otherCart reports whether the order's cart changed in its last two attempts
// that had one: then the plan could not know which child the call asks for.
func (g *gen) otherCart() bool {
	v, _ := g.st.View(context.Background(), g.id)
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

func (g *gen) live() {
	g.conf.months, g.conf.saga, g.conf.void = 1+g.r.Intn(3), g.r.Intn(3), g.r.Intn(5)
	g.conf.shape, g.conf.inSaga, g.conf.job = g.r.Intn(4), g.r.Intn(2), g.r.Intn(3)
	fl := g.flow()
	for range 7 {
		_, err := workflow.RunInline(context.Background(), fl, "x", workflow.Store(g.st), workflow.RunIDOf(g.id))
		g.l("order ends: %v", err)
		g.asked = nil
		if errors.Is(err, journal.ErrUnsettled) {
			g.n["~stopped"]++
			if g.asked = err; !g.otherCart() {
				g.fault("the plan did not ask", "%v", err)
			}
		} else if errors.Is(err, workflow.ErrChanged) {
			g.fault("changed", "%v", err)
		}
		if g.dead || !g.operate() || g.dead {
			return
		}
		g.asked = nil
		if g.r.Intn(4) == 0 && (!g.operate() || g.dead) {
			return
		}
	}
}

// TestMoneyLivesOverThreeLevels is TestMoneyLives for a payment that has a saga,
// children and generations of its own.
func TestMoneyLivesOverThreeLevels(t *testing.T) {
	compareLives(t, 300, []string{"~asked", "~kept", "~phone", "~stopped"}, func(t *testing.T, st journal.InlineStore, seed int64) life {
		g := &gen{t: t, r: rand.New(rand.NewSource(seed)), st: st, id: workflow.RunID("t" + strconv.FormatInt(seed, 10)), seed: seed, bad: map[string]string{}, n: map[string]int{}, nets: map[string]string{}, done: map[string]bool{}}
		g.live()
		return life{g.log, g.bad, g.n}
	})
}
