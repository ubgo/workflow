package lives

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
)

// The errors of the host, each with a code.
var (
	errCard = errors.New("the card is not known")
	errDown = errors.New("the bank is down")
	errShop = errors.New("the order is not ready")
)

// saidBy is an error of the host that says of itself whether it is a no.
type saidBy struct {
	Why  string `json:"why"`
	IsNo bool   `json:"is_no"`
}

func (e saidBy) Error() string   { return e.Why }
func (e saidBy) Permanent() bool { return e.IsNo }

// bothOf is an error of the host with others in it, and no word of its own on what they mean.
type bothOf struct{ all []error }

func (e bothOf) Error() string {
	return fmt.Sprintf("%d calls failed: %v", len(e.all), errors.Join(e.all...))
}
func (e bothOf) Unwrap() []error { return e.all }

// How a body makes one error of those of its two calls.
const (
	joinPlain   = "joined"
	joinTurned  = "joined the other way round"
	joinWrapped = "wrapped in one text"
	joinTyped   = "in a type of the host"
	joinCode    = "beside a code of the host"
	joinMarked  = "marked as permanent" // which the author may not say while a charge stands
	joinTwice   = "joined with a joined one"
)

var allJoins = []string{joinPlain, joinTurned, joinWrapped, joinTyped, joinCode, joinMarked, joinTwice}

var joinStories = func() (out []string) {
	for _, how := range allJoins {
		out = append(out, "two errors "+how)
	}
	return append(out, "a no beside a lost answer", "a no beside a charge", "two times no", "a refund failed beside a no", "an error of the host kept its code")
}()

// joined is what a life of them knows.
type joined struct {
	table *workflow.ErrorCodes
	says  map[string]int // by attempt and call: what the bank says to the first request
	how   string
	backs bool
	heard map[string]error // by path: the error as it was before it was saved
}

// joinErrors makes the order two calls, whose errors its body, or that of a child, returns as
// one. The seeds go through each pair of answers and each way to join, in the order and in a
// child, with what was charged given back or not. That makes 448 orders.
func (m *wordLife) joinErrors(seed int64) {
	said := []int{answers, madeUnheard, neverMade, declines}
	orders := int64(len(said) * len(said) * len(allJoins) * 2 * 2)
	draw := seedDraw(spread(seed, orders))
	j := &joined{table: workflow.NewErrorCodes(), heard: map[string]error{}}
	j.table.MustRegister("bank/card", errCard).MustRegister("bank/down", errDown).MustRegister("shop/notready", errShop)
	if err := workflow.RegisterErrorType[saidBy](j.table, "bank/said"); err != nil {
		m.Fatal(err)
	}
	j.says = map[string]int{callOf(1, 0): said[draw(len(said))], callOf(1, 1): said[draw(len(said))]}
	j.how, j.backs = allJoins[draw(len(allJoins))], draw(2) == 1
	m.isScripted, m.joined = true, j
	b := m.top
	b.job, b.end, b.sold = false, "no", false
	step := wordStep{id: "left", what: stepJoined}
	if draw(2) == 1 {
		kid := &wordBody{name: "flow-both", steps: []wordStep{step}, end: "no"}
		step = wordStep{id: "both", what: stepChild, kid: kid}
	}
	b.steps, b.next = []wordStep{step}, nil
	if (seed+seed/orders)%2 == 0 { // it goes on when both calls are done
		later := *b
		b.next = &later
	}
}

// codes is the table of the host, nil when the life has none.
func (j *joined) codes() *workflow.ErrorCodes {
	if j == nil {
		return nil
	}
	return j.table
}

// asHost is the error of the bank as an action of the host returns it: what it means stays.
func (m *wordLife) asHost(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, errNo):
		return pick(m.r, err, fmt.Errorf("the bank: %w", err), errors.Join(err, errCard), workflow.Permanent(errCard), error(saidBy{"no money", true}),
			errors.Join(saidBy{"no money", true}, errCard))
	}
	return pick(m.r, err, errDown, errors.Join(err, errDown), error(saidBy{"no answer", false}), fmt.Errorf("%w: %w", errDown, saidBy{"no answer", false}),
		// the no of another card stands beside it, and speaks for itself alone
		errors.Join(saidBy{"no answer", false}, workflow.Permanent(errCard)), errors.Join(workflow.Permanent(errCard), saidBy{"no answer", false}))
}

// joinedCalls makes both calls, gives back what the bank told of when one failed, and joins
// the errors.
func (m *wordLife) joinedCalls(ctx workflow.Ctx, at place, s wordStep) (string, error) {
	j := m.joined
	var ids []string
	var errs []error
	calls := []workflow.CallRef{}
	names := []string{"left", "right"}
	if m.view().Generation > 1 { // the paths of its charges say which generation asked
		names = []string{"left-later", "right-later"}
	}
	for i, name := range names {
		c := charge{path: at.at(name), run: at.run, what: s.what, desk: name, gen: at.gen, try: at.attempt}
		id, err := workflow.Do(ctx, name, bankAct{name: s.what, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
			c.key = callKey(ctx)
			x, ok := j.says[callOf(m.attempts(), i)]
			if !ok || m.view().Generation > 1 {
				x = pick(m.r, answers, answers, answers, madeUnheard, neverMade, declines)
			}
			id, err := m.askNow(c, x)
			err = m.asHost(err)
			j.heard[c.path] = err
			return id, err
		}}}, "")
		call, _ := workflow.LastCall(ctx)
		calls = append(calls, call)
		m.hears(at, wordStep{id: name, what: s.what}, err)
		j.hears(m, c.path, err)
		ids, errs = append(ids, id), append(errs, err)
	}
	left := errors.Join(errs...)
	if left == nil {
		delete(j.heard, at.path)
		return strings.Join(ids, " "), nil
	}
	m.tellPair(at, names, errs)
	for i, name := range names {
		path := at.at(name)
		if !j.backs || workflow.IsPermanent(errs[i]) {
			continue
		}
		of := func() []*charge { return m.current(path) }
		_, err := workflow.Do(workflow.Compensating(ctx, calls[i]), name+"-back", bankAct{name: "refund", provider: provider{true,
			func(ctx context.Context, _ string) (string, error) {
				return m.giveBack(name+" "+callKey(ctx), path, of)
			},
		}}, "")
		if errs = append(errs, err); err != nil {
			m.count["a refund failed beside a no"]++
		}
	}
	err := j.join(slices.DeleteFunc(slices.Clone(errs), func(err error) bool { return err == nil }))
	m.count["two errors "+j.how]++
	m.saidNo[at.path] = workflow.IsPermanent(err)
	m.holdJoinedNo(at, err, errs)
	j.heard[at.path] = err
	return "", err
}

// tellPair counts what the two calls came to.
func (m *wordLife) tellPair(at place, names []string, errs []error) {
	no := 0
	for _, err := range errs {
		if workflow.IsPermanent(err) {
			no++
		}
	}
	stand := len(m.current(at.at(names[0]))) + len(m.current(at.at(names[1])))
	switch {
	case no == 2:
		m.count["two times no"]++
	case no == 1 && slices.Contains(errs, nil) && stand > 0:
		m.count["a no beside a charge"]++
	case no == 1 && !slices.Contains(errs, nil):
		m.count["a no beside a lost answer"]++
	}
}

// holdJoinedNo holds what the joined error says to those in it: it is a no when each of them
// is one, and only then, unless the author marked it.
func (m *wordLife) holdJoinedNo(at place, err error, errs []error) {
	isNo := workflow.IsPermanent(err)
	i := slices.IndexFunc(errs, func(err error) bool { return err != nil && !workflow.IsPermanent(err) })
	switch {
	case !isNo && i < 0:
		m.lie("errors that are each a no are none when they are joined", "%s: %v", at.path, err)
	case isNo && i >= 0 && m.joined.how != joinMarked:
		m.lie("a no speaks for the failed call beside it", "%s: %v is a no, and nobody knows what became of this one: %v", at.path, err, errs[i])
	}
}

// join makes one error of them.
func (j *joined) join(errs []error) error {
	switch j.how {
	case joinTurned:
		errs = slices.Clone(errs)
		slices.Reverse(errs)
	case joinWrapped:
		err := errs[0]
		for _, next := range errs[1:] {
			err = fmt.Errorf("%w, and then %w", err, next)
		}
		return err
	case joinTyped:
		return bothOf{errs}
	case joinCode:
		return errors.Join(append([]error{errShop}, errs...)...)
	case joinMarked:
		return workflow.Permanent(errors.Join(errs...))
	case joinTwice:
		return errors.Join(errors.Join(errs[0]), fmt.Errorf("the rest: %w", errors.Join(append(errs[1:], errShop)...)))
	}
	return errors.Join(errs...)
}

// hears holds the error of a call to the one that was saved for it: it has the same codes,
// on the pass that saved it and on each one after.
func (j *joined) hears(m *wordLife, path string, err error) {
	if j == nil || err == nil || errors.Is(err, errDied) {
		return
	}
	was, ok := j.heard[path]
	if !ok || was == nil {
		return
	}
	for _, code := range []error{errCard, errDown, errShop} {
		if errors.Is(was, code) != errors.Is(err, code) {
			m.lie("an error of the host lost its code, or got another", "%s: %v: it was %v, and is %v", path, code, was, err)
		}
		if errors.Is(err, code) {
			m.count["an error of the host kept its code"]++
		}
	}
	var before, after saidBy
	if errors.As(was, &before) != errors.As(err, &after) {
		m.lie("an error of the host lost its value, or got one", "%s: it was %v, and is %v", path, was, err)
	}
}
