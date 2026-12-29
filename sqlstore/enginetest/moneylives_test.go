package enginetest_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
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
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// This is the root package's moneylives_test.go over a SQL store. The model of
// the provider and the operator is the same, and must stay so: a life here is
// compared, line by line, with the same life on a memory journal.

// money is a random life of an order that pays through a child and gives the
// payment back when no courier comes, run with real flows over a journal: the
// charge sits in the child, in a child of it, in one below that, as a Do or as
// a plain job; the price changes between attempts; the child may continue as
// new; the card and the refund declare a key or not; tries lose their replies;
// the customer pays a refunded charge another way, and the operator says that it
// stands; and an operator resets, once or twice in a row, saying more (NextKey,
// KeepCompensated) only when the library asks. The provider here knows what
// really happened.
type money struct {
	t     *testing.T
	r     *rand.Rand
	st    journal.InlineStore
	id    workflow.RunID // the order's
	log   []string
	bad   map[string]string // each kind of fault: how it showed first
	count map[string]int
	seed  int64

	shape, refundBy      string
	months               int
	cardKeyed, backKeyed bool
	voidsFailed          bool // the order voids a payment that failed too
	cards                bool // the payment gives card A back when its receipt fails, and pays with card B

	sends   []*send
	backs   map[string]bool // refund key: it was answered done
	payRun  workflow.RunID  // the payment child that runs now, or ran last
	payTry  int             // its attempt
	backTry int             // tries of the refund in this attempt
	backOK  bool            // the refund of this attempt was answered done
}

// send is one charge asked of the provider.
type send struct {
	key      string
	run      workflow.RunID
	try      int
	outcome  string // done, no, unknown
	acted    bool
	returned bool   // given back, by the order, by the payment itself or by a person
	own      int    // the attempt of the payment that tried to give it back itself: its result says nothing of it
	ownLost  bool   // and got no answer
	told     bool   // a plan said that it is made again with no key to dedupe it
	name     string // the call of the payment that made it, as KeepCompensated takes it
}

func (m *money) l(s string, a ...any) { m.log = append(m.log, fmt.Sprintf(s, a...)) }

func (m *money) fault(kind, s string, a ...any) {
	m.count[kind]++
	if m.bad[kind] == "" {
		m.bad[kind] = fmt.Sprintf("%s\n%s", fmt.Sprintf(s, a...), strings.Join(m.log, "\n"))
	}
}

var errLost, errNo = errors.New("the reply was lost"), workflow.Permanent(errors.New("declined"))

// charge asks the card for a payment.
func (m *money) charge(key, price string) (string, error) {
	if m.cardKeyed {
		for _, s := range m.sends {
			if s.key == key && s.acted { // the provider gives back its stored answer
				m.sends = append(m.sends, &send{key: key, run: m.payRun, try: m.payTry, outcome: "done"})
				m.l("  card %s by %s a%d: the stored charge", price, m.payRun, m.payTry)
				return key, nil
			}
		}
	}
	s := &send{key: key, run: m.payRun, try: m.payTry, outcome: "done", acted: true}
	m.sends = append(m.sends, s)
	switch m.r.Intn(6) {
	case 0:
		s.outcome, s.acted = "no", false
	case 1:
		s.outcome, s.acted = "unknown", m.r.Intn(2) == 0
	}
	m.l("  card %s by %s a%d: %s, charged %v", price, m.payRun, m.payTry, s.outcome, s.acted)
	switch s.outcome {
	case "no":
		return "", errNo
	case "unknown":
		return "", errLost
	}
	return key, nil
}

// last are the charges of the payment child's last attempt that happened, by
// whichever of its tries a stored answer names.
func (m *money) last() []*send {
	var out []*send
	for _, s := range m.sends {
		if s.run != m.payRun || s.try != m.payTry {
			continue
		}
		for _, x := range m.sends {
			if x.acted && (x == s || m.cardKeyed && x.key == s.key) && !slices.Contains(out, x) {
				out = append(out, x)
			}
		}
	}
	return out
}

// owed are those the payment told the order about: not a card it gave back
// itself, whatever became of that since.
func (m *money) owed() []*send {
	return slices.DeleteFunc(m.last(), func(s *send) bool { return s.own == m.payTry })
}

// ownBack is the payment giving back a card itself, since its receipt failed.
func (m *money) ownBack(key, charge string) error {
	last := m.last()
	s := last[slices.IndexFunc(last, func(s *send) bool { return s.key == charge })]
	switch {
	case m.backs[key]:
		m.l("  the payment gives card A back: the stored answer")
		if !s.returned {
			m.fault("own refund", "the payment's refund of %s is answered by an old one, and nothing goes back", charge)
		}
	case m.r.Intn(6) == 0:
		m.l("  the payment gives card A back: the reply was lost, not refunded")
		s.own, s.ownLost = m.payTry, true
		return errLost
	default:
		m.l("  the payment gives card A back: done")
		s.returned, m.backs[key] = true, true
	}
	s.own, s.ownLost = m.payTry, false
	return nil
}

// giveBack refunds what the payment's last attempt charged. A provider that
// gets no key says "already refunded", a plain no, when it is asked again.
func (m *money) giveBack(key string) error {
	m.backTry++
	open := slices.ContainsFunc(m.owed(), func(s *send) bool { return !s.returned })
	how := m.r.Intn(6)
	switch {
	case m.backKeyed && m.backs[key]:
		m.l("  refund: the stored answer")
		m.backOK = true
		return nil
	case !open && m.backTry > 1:
		m.l("  refund: already refunded")
		return errNo
	case how == 0:
		m.l("  refund: no")
		return errNo
	case how <= 2 && m.r.Intn(2) == 0:
		m.l("  refund: the reply was lost, not refunded")
		return errLost
	}
	for _, s := range m.owed() {
		s.returned = true
	}
	m.backs[key] = true
	if how <= 2 {
		m.l("  refund: the reply was lost, refunded")
		return errLost
	}
	m.l("  refund: done")
	m.backOK = true
	return nil
}

// provider makes an action, with a key or without.
type provider struct {
	keyed bool
	fn    func(ctx context.Context, in string) (string, error)
}

func (a provider) Name() string                                       { return "act" }
func (a provider) Keyed() bool                                        { return a.keyed }
func (a provider) Run(ctx context.Context, in string) (string, error) { return a.fn(ctx, in) }

var twice = workflow.RetryPolicy{Attempts: 2, Initial: time.Nanosecond}

func (m *money) order() workflow.Flow[string, string] {
	card := provider{m.cardKeyed, func(ctx context.Context, v string) (string, error) { return m.charge(callKey(ctx), v) }}
	back := provider{m.backKeyed, func(ctx context.Context, _ string) (string, error) { return "", m.giveBack(callKey(ctx)) }}
	chance := func(ctx workflow.Ctx, id string, n int, why string) error {
		_, err := workflow.Run(ctx, id, func(context.Context) (string, error) {
			if m.r.Intn(n) == 0 {
				m.l("  %s", why)
				return "", workflow.Permanent(errors.New(why))
			}
			return "", nil
		}, workflow.ReadOnly())
		return err
	}
	chargeDo := workflow.Define("charge", func(ctx workflow.Ctx, v string) (string, error) { return workflow.Do(ctx, "card", card, v) })
	chargeJob := workflow.Define("chargejob", func(ctx workflow.Ctx, v string) (string, error) {
		if !m.cardKeyed {
			own, _ := m.st.View(context.Background(), workflow.Info(ctx).Ref.ID) // it never reads its key, so the model does
			return m.charge(own.BodyKey, v)
		}
		return m.charge(callKey(ctx), v)
	})
	own := provider{true, func(ctx context.Context, charge string) (string, error) { return "", m.ownBack(callKey(ctx), charge) }}
	middle := workflow.Define("middle", func(ctx workflow.Ctx, v string) (string, error) { return workflow.Call(ctx, "charge", chargeDo, v) })
	var again workflow.Flow[string, string]
	pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
		i := workflow.Info(ctx)
		if m.payRun != i.Ref.ID && m.payRun != "" {
			m.checkNew(i.Ref.ID)
		}
		if v, err := m.st.View(context.Background(), i.Ref.ID); err == nil { // the body itself cannot read its attempt
			m.payRun, m.payTry = i.Ref.ID, v.Attempt
		}
		if err := chance(ctx, "check", 6, "the check before the charge failed"); err != nil {
			return "", err
		}
		price, err := workflow.Run(ctx, "quote", func(context.Context) (string, error) { return strconv.Itoa(90 + 10*m.r.Intn(2)), nil }, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
		price += "/" + v
		charge := func(which string) (got string, err error) {
			switch m.shape {
			case "do":
				got, err = workflow.Do(ctx, "card", card, price+which)
			case "child":
				got, err = workflow.Call(ctx, "charge", chargeDo, price+which)
			case "job":
				got, err = workflow.Call(ctx, "charge", chargeJob, price+which)
			case "deep":
				got, err = workflow.Call(ctx, "middle", middle, price+which)
			}
			if err == nil {
				m.took(got)
			}
			return got, err
		}
		got, err := charge("")
		if err != nil {
			return "", err
		}
		if m.cards {
			ref, _ := workflow.LastCall(ctx)
			m.named(got, i.Generation, ref)
			if chance(ctx, "receipt", 2, "the receipt of card A failed") != nil {
				if _, err := workflow.Do(workflow.Compensating(ctx, ref), "giveback", own, got); err != nil {
					return "", err
				}
				if got, err = charge("/B"); err != nil {
					return "", err
				}
			}
		}
		if err := chance(ctx, "label", 4, "the label after the charge failed"); err != nil {
			return "", err
		}
		if n, _ := strconv.Atoi(v); n < m.months {
			return "", again.ContinueAsNew(ctx, strconv.Itoa(n+1))
		}
		return got, nil
	})
	again = pay
	backDo := workflow.Define("refund", func(ctx workflow.Ctx, v string) (string, error) {
		return workflow.Do(ctx, "back", back, v, workflow.Retry(twice))
	})
	backJob := workflow.Define("refundjob", func(ctx workflow.Ctx, v string) (string, error) {
		if !m.backKeyed {
			return "", m.giveBack("") // a body that never reads its key
		}
		return back.fn(ctx, v)
	}, workflow.JobRetry(twice))
	return workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) {
		_, perr := workflow.Call(ctx, "pay", pay, "1")
		ref, _ := workflow.LastCall(ctx)
		err := perr
		if err == nil {
			_, err = workflow.Run(ctx, "courier", func(context.Context) (string, error) {
				if m.r.Intn(4) != 0 {
					m.l("  no courier")
					return "", workflow.Permanent(errors.New("no courier"))
				}
				m.ship()
				return "", nil
			}, workflow.ReadOnly())
		}
		if err == nil || perr != nil && !m.voidsFailed {
			return "", err
		}
		undo := workflow.Compensating(ctx, ref)
		switch m.refundBy {
		case "do":
			_, _ = workflow.Do(undo, "back", back, v, workflow.Retry(twice))
		case "child":
			_, _ = workflow.Call(undo, "back", backDo, v)
		case "job":
			_, _ = workflow.Call(undo, "back", backJob, v)
		}
		return "", err
	})
}

func callKey(ctx context.Context) string { k, _ := workflow.CallKey(ctx); return k }

// checkNew: a new payment child charges under new keys, so nothing an older
// one charged may stand by now, unless a plan told a person that it would be made
// again with nothing to dedupe it.
func (m *money) checkNew(id workflow.RunID) {
	// A charge with no key whose child runs again once its input came back after
	// another one: no plan knows which input a call will have, so nobody is told.
	cameBack := func(s *send) bool {
		return !m.cardKeyed && slices.ContainsFunc(m.sends, func(x *send) bool {
			return x.key == s.key && x.run == s.run && x.try > s.try && slices.ContainsFunc(m.sends, func(y *send) bool {
				return y.run == s.run && y.key != s.key && s.try < y.try && y.try < x.try
			})
		})
	}
	for _, s := range m.sends {
		if s.acted && !s.returned && !s.told && !cameBack(s) {
			m.fault("charge", "payment %s starts while a charge of %s in attempt %d stands", id, s.run, s.try)
		}
	}
}

func (m *money) ship() {
	m.l("  shipped")
	paid := m.owed()
	if len(paid) == 0 || slices.ContainsFunc(paid, func(s *send) bool { return s.returned }) {
		m.fault("ship, refund by "+m.refundBy, "shipped on a payment that was given back")
	}
}

func (m *money) reset(req journal.ResetRequest) error {
	b, err := m.st.Begin(context.Background(), journal.BeginRequest{Run: m.id, Operator: true, Now: time.Now()})
	if err != nil {
		return err
	}
	plan, _ := journal.PlanReset(m.view(m.id), req, func(id workflow.RunID) (journal.View, error) { return m.st.View(context.Background(), id) })
	req.Now = time.Now()
	if _, err = m.st.Reset(context.Background(), m.id, b.Lease, req); err != nil {
		_, _ = m.st.Settle(context.Background(), b.Lease, journal.Settlement{Run: m.id, Abandon: true, Now: time.Now()})
	}
	m.l("reset from %s next %v kept %v: %v", req.From, req.NextKey, req.KeepCompensated, err)
	for _, s := range m.sends {
		s.told = s.told || err == nil && !m.cardKeyed && s.acted && s.run == m.payRun && !m.sentAfter(s) && slices.ContainsFunc(plan.Notes, func(n string) bool {
			return strings.Contains(n, "with no key a provider could match") || strings.Contains(n, "never read its key")
		})
	}
	return err
}

// sentAfter reports whether a later attempt of the payment sent anything: a plan
// speaks of the newest attempt that did.
func (m *money) sentAfter(s *send) bool {
	return slices.ContainsFunc(m.sends, func(x *send) bool { return x.run == s.run && x.try > s.try })
}

func (m *money) view(id workflow.RunID) journal.View {
	v, err := m.st.View(context.Background(), id)
	if err != nil {
		m.t.Fatal(err)
	}
	return v
}

// paidByPhone is a customer who pays a refunded charge another way, and the
// operator who says so: the charge stands, and its next refund is another
// request, or the provider answers it from its store and gives nothing back.
func (m *money) paidByPhone(from string) bool {
	last := m.owed()
	if !m.backOK || len(last) == 0 || m.r.Intn(3) > 0 {
		return false
	}
	m.l("the customer pays by phone")
	for _, s := range last {
		s.returned = false
	}
	if m.reset(journal.ResetRequest{From: from, KeepCompensated: []string{"pay#0"}}) == nil {
		m.count["paid by phone"]++
		return true
	}
	for _, s := range last { // it cannot be kept: he gets it back
		s.returned = true
	}
	return false
}

// took notes a charge the payment got from a child that a reset kept as it
// ended: it is of this attempt now, though nobody asked the provider.
func (m *money) took(key string) {
	mine := func(s *send) bool { return s.key == key && s.run == m.payRun }
	if slices.ContainsFunc(m.sends, func(s *send) bool { return mine(s) && s.try == m.payTry }) {
		return
	}
	for _, s := range slices.Backward(m.sends) {
		if mine(s) && s.acted {
			m.l("  the payment takes the kept charge %s", key)
			s.try = m.payTry
			return
		}
	}
}

// named notes which call of the payment made a charge.
func (m *money) named(key string, generation int, ref workflow.CallRef) {
	for _, s := range m.sends {
		if s.key == key {
			s.name = fmt.Sprintf("g%d/%s", generation, ref.Key())
		}
	}
}

// cardAByPhone is a customer who pays by phone the card that the payment gave
// back itself, and an operator who says so and keeps the payment as it ended.
// Whatever the order gives back later is not that card.
func (m *money) cardAByPhone(from string) bool {
	for _, s := range m.last() {
		if s.own != m.payTry || !s.returned || s.name == "" || m.r.Intn(2) > 0 {
			continue
		}
		v, err := m.st.View(context.Background(), m.payRun)
		if err != nil {
			return false
		}
		name := s.name
		if v.Generation == 1 {
			name = strings.TrimPrefix(name, "g1/")
		}
		m.l("the customer pays card A by phone")
		s.returned = false
		for _, keep := range [][]string{{"pay#0/" + name}, {"pay#0/" + name, "pay#0"}} {
			if len(keep) > 1 && slices.ContainsFunc(m.owed(), func(s *send) bool { return s.returned }) {
				break
			}
			if m.reset(journal.ResetRequest{From: from, KeepDone: true, KeepCompensated: keep}) == nil {
				m.count["card A by phone"]++
				return true
			}
		}
		s.returned = true
	}
	return false
}

// operate resets the order, and answers what the library asks; first says that
// the order ran since the last reset.
func (m *money) operate(first bool) bool {
	from := []string{"pay#0", "courier#0"}[m.r.Intn(2)]
	v, err := m.st.View(context.Background(), m.id)
	if err != nil {
		m.fault("other", "view: %v", err)
		return false
	}
	if !slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == from }) {
		from = "pay#0"
	}
	if len(v.Records) == 0 {
		from = journal.FromBody
	}
	if first && (m.cards && m.cardAByPhone(from) || m.paidByPhone(from)) {
		return true
	}
	if err = m.reset(journal.ResetRequest{From: from}); err == nil {
		return true
	}
	if !errors.Is(err, workflow.ErrMisuse) {
		m.fault("other", "reset: %v", err)
		return false
	}
	if e := err.Error(); strings.Contains(e, "child pay#0") && strings.Contains(e, "stands or may, and nothing says") && !m.mayStand() {
		m.fault("alarm", "refused though nothing of an earlier attempt stands or may")
	}
	if !slices.ContainsFunc(m.owed(), func(s *send) bool { return s.returned }) {
		if m.reset(journal.ResetRequest{From: from, KeepCompensated: []string{"pay#0"}}) == nil {
			return true
		}
	}
	for _, s := range m.sends { // a person gives back what stands, and says so
		s.returned = s.returned || s.acted
	}
	for range 5 { // each refusal names the whole request that answers it
		req := wayOn(m.t, err)
		if from != "pay#0" && len(req.NextKey) > 0 && req.From != journal.FromBody { // the call may be before the point
			req.From = "pay#0"
		}
		if err = m.reset(req); err == nil || !errors.Is(err, workflow.ErrMisuse) {
			break
		}
	}
	if err != nil {
		m.fault("other", "no way on: %v", err)
		return false
	}
	return true
}

// mayStand reports whether the payment child's earlier attempts sent a charge
// that was done or got no answer, which the last one did not reach: a body
// reaches an older one only when it ends done (design 4.7).
func (m *money) mayStand() bool {
	if slices.ContainsFunc(m.last(), func(s *send) bool { return s.own > 0 && (!s.returned || s.ownLost) }) { // card A, paid by phone, or nobody knows
		return true
	}
	return slices.ContainsFunc(m.sends, func(s *send) bool {
		return s.run == m.payRun && s.try < m.payTry && s.outcome != "no" &&
			!slices.ContainsFunc(m.sends, func(x *send) bool {
				return x.run == s.run && x.key == s.key && x.try == m.payTry && (m.shape != "job" || x.outcome == "done")
			})
	})
}

func pick[T any](r *rand.Rand, of ...T) T { return of[r.Intn(len(of))] }

func (m *money) live() {
	m.shape, m.months = pick(m.r, "do", "child", "job", "deep"), 1+m.r.Intn(2)
	m.cardKeyed, m.backKeyed, m.voidsFailed = m.r.Intn(3) > 0, m.r.Intn(2) == 0, m.r.Intn(2) == 0
	m.refundBy, m.cards = pick(m.r, "do", "child", "job"), m.r.Intn(2) == 0
	m.l("seed %d: the charge is made by %s, keyed %v, %d months; the refund by %s, keyed %v, of a failed payment too %v, a second card %v", m.seed, m.shape, m.cardKeyed, m.months, m.refundBy, m.backKeyed, m.voidsFailed, m.cards)
	fl := m.order()
	for range 7 {
		m.backTry, m.backOK = 0, false
		_, err := workflow.RunInline(context.Background(), fl, "x", workflow.Store(m.st), workflow.RunIDOf(m.id))
		m.l("order ends: %v", err)
		if !m.operate(true) {
			return
		}
		if m.r.Intn(3) == 0 { // and once more, before a worker took it up
			m.count["two resets in a row"]++
			if !m.operate(false) {
				return
			}
		}
	}
}

var firstOffer = regexp.MustCompile(`reset (?:run \S+ )?from (\S+) with (?:NextKey\(([^)]*)\))?(?: and )?(?:KeepCompensated\(([^)]*)\))?(?: and )?(KeepDoneChildren\(\))?(?: and )?(DropTakenSignals\(\))?`)

// wayOn is the first whole request a refusal writes out, for an operator who does
// what it says and thinks no further.
func wayOn(t *testing.T, refusal error) journal.ResetRequest {
	t.Helper()
	m := firstOffer.FindStringSubmatch(refusal.Error())
	if m == nil {
		t.Fatalf("a refusal with no way on: %v", refusal)
	}
	names := func(list string) (out []string) {
		for _, q := range strings.Split(list, ", ") {
			if q != "" {
				out = append(out, strings.Trim(q, `"`))
			}
		}
		return out
	}
	return journal.ResetRequest{From: m[1], NextKey: names(m[2]), KeepCompensated: names(m[3]), KeepDone: m[4] != "", DropSignals: m[5] != ""}
}

// aLife lives one life over a store. The order's id is its own, so many lives
// share a store.
func aLife(t *testing.T, st journal.InlineStore, seed int64) *money {
	m := &money{t: t, r: rand.New(rand.NewSource(seed)), st: st, id: workflow.RunID("o" + strconv.FormatInt(seed, 10)), seed: seed,
		bad: map[string]string{}, count: map[string]int{}, backs: map[string]bool{}}
	m.live()
	return m
}

var madeID = regexp.MustCompile(`\b[a-z]_[0-9a-f]{16,}\b`)

// story is the log of a life with the ids the library made numbered as they
// came, so that two lives of one seed compare.
func story(log []string) string {
	ids := map[string]string{}
	return madeID.ReplaceAllStringFunc(strings.Join(log, "\n"), func(id string) string {
		if ids[id] == "" {
			ids[id] = "#" + strconv.Itoa(len(ids)+1)
		}
		return ids[id]
	})
}

// throughBackend is a store whose operator works the way an engine's does:
// takes the run's lease, resets it, or gives it back, through the backend.
type throughBackend struct {
	*sqlstore.Store
	be   *sqlstore.Backend
	held *sync.Map // run: the operator's lease
}

func (b throughBackend) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if !req.Operator {
		return b.Store.Begin(ctx, req)
	}
	lease, err := b.be.AcquireForOperator(ctx, req.Run)
	b.held.Store(req.Run, lease)
	return journal.Begun{Lease: lease}, err
}

func (b throughBackend) Reset(ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	return b.be.Reset(ctx, run, lease, req)
}

func (b throughBackend) Settle(ctx context.Context, lease journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if l, _ := b.held.Load(s.Run); s.Abandon && l == lease {
		return b.be.Settle(ctx, lease, s)
	}
	return b.Store.Settle(ctx, lease, s)
}

// TestMoneyLives: no life of an order over a SQL store charges twice, ships on
// a refunded payment or leaves an operator without a way on, and each goes just
// as it does on the memory journal. WF_LIVES and WF_LIVES_FROM choose the lives.
func TestMoneyLives(t *testing.T) {
	compareLives(t, 200, []string{"paid by phone", "card A by phone", "two resets in a row"}, func(t *testing.T, st journal.InlineStore, seed int64) life {
		m := aLife(t, st, seed)
		return life{m.log, m.bad, m.count}
	})
}

// life is what a life did: its log, its faults, and how often each of its
// stories came.
type life struct {
	log   []string
	bad   map[string]string
	count map[string]int
}

// compareLives lives n lives on each engine and on a memory journal, and
// reports each fault, each difference, and each story that no life had.
func compareLives(t *testing.T, n int64, stories []string, live func(*testing.T, journal.InlineStore, int64) life) {
	const workers = 8
	if v, err := strconv.ParseInt(os.Getenv("WF_LIVES"), 10, 64); err == nil {
		n = v
	}
	from, _ := strconv.ParseInt(os.Getenv("WF_LIVES_FROM"), 10, 64)
	each(t, func(t *testing.T, e enginetest.Engine) {
		s := e.Open(t, e.Loc(t))
		st := throughBackend{s, s.Backend(), &sync.Map{}}
		var (
			mu    sync.Mutex
			bad   = map[string]string{}
			count = map[string]int{}
		)
		t.Run("lives", func(t *testing.T) { // it ends when all its workers have
			for w := range int64(workers) {
				t.Run(strconv.FormatInt(w, 10), func(t *testing.T) {
					t.Parallel()
					for seed := from + w; seed < from+n; seed += workers {
						got, want := live(t, st, seed), live(t, journal.NewMemoryJournal(), seed)
						if a, b := story(got.log), story(want.log); a != b {
							got.bad["another life"] = fmt.Sprintf("seed %d goes this way:\n%s\nand on the memory journal:\n%s", seed, a, b)
							got.count["another life"]++
						}
						mu.Lock()
						for k, c := range got.count {
							count[k] += c
						}
						for k, s := range got.bad {
							if bad[k] == "" {
								bad[k] = s
							}
						}
						mu.Unlock()
					}
				})
			}
		})
		for _, story := range stories {
			if n >= 100 && count[story] == 0 {
				t.Errorf("no life had %q, so nothing was proven about it", story)
			}
			t.Logf("%s: %d", story, count[story])
		}
		for _, kind := range slices.Sorted(maps.Keys(bad)) {
			t.Errorf("%s, %d times: %s", kind, count[kind], bad[kind])
		}
	})
}
