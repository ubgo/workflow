package lives

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
)

// Several calls of one action under one id. A release before the second attempt adds one,
// takes one away or puts them in another order. The place of a call ("s1#1") is then that of
// another one, and its request, which has its key by its input, is found at another place.

// layoutsBefore are the prices of the calls of the first attempt, in order.
var layoutsBefore = [][]string{{firstPrice}, {firstPrice, firstPrice}, {firstPrice, otherPrice}, {otherPrice, firstPrice}}

// layoutsAfter are those of the attempts after it.
var layoutsAfter = append([][]string{{}, {otherPrice}}, layoutsBefore...)

// layouts are what the seed names of them.
type layouts struct {
	path  string           // of the step whose calls the seed names
	of    map[int][]string // its prices, by attempt; later ones have those of the second
	says  map[string]int   // what the bank says to a call of it when it is first asked, by attempt and number
	backs bool             // from the second attempt on, each call that was done is given back
	drawn map[string][]string
}

// layCalls makes the order one step of several calls. The seed names the calls of the first
// two attempts, what each hears, and whether the second gives them back.
func (m *wordLife) layCalls(seed int64) {
	first, second := []int{answers, madeUnheard, declines}, []int{answers, declines}
	draw := seedDraw(spread(seed, int64(len(layoutsBefore)*len(layoutsAfter)*len(first)*len(first)*len(second)*len(second)*2)))
	m.isScripted, m.next = true, map[int]int{}
	m.prices = &prices{sent: map[string]string{}, open: map[string]map[string]bool{}}
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	m.layout = &layouts{
		path:  b.steps[0].id,
		of:    map[int][]string{1: layoutsBefore[draw(len(layoutsBefore))], 2: layoutsAfter[draw(len(layoutsAfter))]},
		says:  map[string]int{},
		drawn: map[string][]string{},
	}
	for attempt, said := range [][]int{first, second} {
		for i := range 2 {
			m.layout.says[callOf(attempt+1, i)] = said[draw(len(said))]
		}
	}
	m.layout.backs = draw(2) == 1
	if m.r.Intn(8) > 0 { // in the others the resets come in the second generation
		b.failsUntil(2)
	}
}

func callOf(attempt, i int) string { return fmt.Sprintf("%d#%d", attempt, i) }

// pricesOf are the prices of the calls that the attempt makes. A step of which the seed says
// nothing has the same in every attempt.
func (m *wordLife) pricesOf(at place, path string) []string {
	if at.gen == 1 && path == m.layout.path {
		return m.layout.of[min(at.attempt, 2)]
	}
	id, drawn := fmt.Sprintf("%s %s %d", at.run, path, at.gen), layoutsAfter
	if m.mixed != nil { // there a release may change them in each attempt that makes the first of them
		id, drawn = fmt.Sprintf("%s %d", id, m.madeIn(at, path[strings.LastIndex(path, "/")+1:])), layoutsBefore
	}
	if _, ok := m.layout.drawn[id]; !ok {
		m.layout.drawn[id] = pick(m.r, drawn...)
	}
	return m.layout.drawn[id]
}

// laidCalls makes the calls of the step, one after the other, and goes on when one fails.
func (m *wordLife) laidCalls(ctx workflow.Ctx, at place, s wordStep) (string, error) {
	path := at.at(s.id)
	prices := m.pricesOf(at, path)
	if at.gen == 1 && at.attempt == 2 && path == m.layout.path && !slices.Equal(prices, m.layout.of[1]) {
		m.count["a release changed which calls there are"]++
	}
	var all []string
	var failed error
	had := map[string]int{}
	for i, price := range prices {
		one := s
		if i > 0 { // the first has the name of the step, as undo and Standings are read (pathOf)
			one.id = fmt.Sprintf("%s#%d", s.id, i)
			m.count["a second call under one id"]++
		}
		c := charge{
			path: at.at(one.id), run: at.run, what: s.what, gen: at.gen, try: at.attempt,
			desk: fmt.Sprintf("%s at %s, number %d", s.id, price, had[price]),
		}
		had[price]++
		id, err := workflow.Do(ctx, s.id, bankAct{name: s.what, provider: provider{true, func(ctx context.Context, price string) (string, error) {
			c.key = callKey(ctx)
			delete(m.next, at.attempt) // it was for the call before this one
			if said, ok := m.layout.says[callOf(at.attempt, i)]; ok && at.gen == 1 && path == m.layout.path {
				delete(m.layout.says, callOf(at.attempt, i))
				m.next[at.attempt] = said
			}
			return m.askAt(c, price)
		}}}, price)
		m.hears(at, one, err)
		failed = errors.Join(failed, err)
		if err != nil {
			continue
		}
		if m.layout.backs && at.attempt > 1 {
			if err := m.refundLaid(ctx, c.path, s, id); err != nil {
				failed = errors.Join(failed, err)
				all = append(all, id)
			}
			continue
		}
		all = append(all, id)
	}
	return strings.Join(all, " "), failed
}

// refundLaid gives back the call just made. The refunds have one id too, and each has the
// charge as its input.
func (m *wordLife) refundLaid(ctx workflow.Ctx, path string, s wordStep, id string) error {
	call, ok := workflow.LastCall(ctx)
	if !ok {
		return errors.New("setting: there is no last call")
	}
	refund := provider{true, func(ctx context.Context, id string) (string, error) {
		return m.giveBack(s.id+" "+callKey(ctx), path, func() []*charge { return m.told(id) })
	}}
	_, err := workflow.Do(workflow.Compensating(ctx, call), s.id+"-back", bankAct{name: "refund", provider: refund}, id)
	return err
}
