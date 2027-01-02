package lives

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// What an item of a Spawn comes to in the first attempt, besides what the bank says.
const paidThenFailed = -1

// The ways an operator starts a Spawn again.
const (
	againPlain = iota
	againKeepDone
	againNewItem  // one item gets a new key
	againNewGroup // all of them do
	waysAgain
)

// itemScript is what the seed names of a Spawn of two items: what each comes to in the first
// attempt, how the operator goes on, and what the bank says to each in the next one.
type itemScript struct {
	said  map[string][]int // by item, what the bank says to its next requests
	fails map[string]bool  // the items that fail after they paid
	again int
}

// spawnScripts are all orders that spawnScript makes.
const spawnScripts = 400

var itemsOfSpawn = []string{"x", "y", "z"}

// What a Spawn can have in its list, besides two items.
const (
	spawnOfNone = "a Spawn of an empty list"
	spawnOfOne  = "a Spawn of one item"
	otherList   = "a Spawn whose list is another one in a later attempt"
)

// spawnScript makes the order one Spawn. Every pair of what its two items come to is met by
// every way on, and by every pair of a yes and a no after it.
func (m *wordLife) spawnScript(seed int64) {
	first := []int{answers, paidThenFailed, madeUnheard, neverMade, declines}
	next := []int{answers, declines}
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	b.failsUntil(2)
	b.steps[0].goesOn, b.steps[0].lists = false, [2]int{2, 2}
	m.items = itemScript{said: map[string][]int{}, fails: map[string]bool{}}
	m.isScripted = true
	n := int(spread(seed, spawnScripts))
	for _, item := range itemsOfSpawn[:2] {
		said := first[n%len(first)]
		n /= len(first)
		m.items.fails[item] = said == paidThenFailed
		m.items.said[item] = []int{max(said, answers)}
	}
	m.items.again = n % waysAgain
	n /= waysAgain
	for _, item := range itemsOfSpawn[:2] {
		m.items.said[item] = append(m.items.said[item], next[n%len(next)])
		n /= len(next)
	}
}

// spawnItems pays with a child for each item and waits for all.
func (m *wordLife) spawnItems(ctx workflow.Ctx, path string, s wordStep) (string, error) {
	pay := workflow.Define("pay-"+s.id, func(ctx workflow.Ctx, item string) (string, error) {
		at := m.whereIsItem(ctx, path)
		id, err := workflow.Do(ctx, "charge", bankAct{name: stepSpawn, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
			c := charge{path: at.at("charge"), run: at.run, what: stepSpawn, desk: s.id + item, key: callKey(ctx), gen: at.gen, try: at.attempt}
			return m.askFor(item, c)
		}}}, item)
		if err == nil && at.attempt == 1 && m.items.fails[item] {
			return "", errors.New("no courier for " + item)
		}
		return id, err
	})
	group, err := workflow.Spawn(ctx, s.id, pay, m.itemsOf(ctx, s))
	if err != nil {
		return "", err
	}
	res, err := workflow.Wait(ctx, s.id+"-all", group.Done())
	if err != nil {
		return "", err
	}
	if res.Failed+res.Cancelled > 0 {
		m.count["a Spawn of which an item failed"]++
		return m.toldOfItems(ctx, path, s, res), fmt.Errorf("%d of %d items failed", res.Failed+res.Cancelled, group.Size())
	}
	var ids []string
	for _, c := range res.Children {
		ids = append(ids, c.Out)
	}
	return strings.Join(ids, " "), nil
}

// toldOfItems is what the body tells its caller of a Spawn of which an item failed. Half of the time
// it asks the bank. Else it tells of the items alone that ended done, as most flows do, and nobody
// above it knows of the rest.
func (m *wordLife) toldOfItems(ctx workflow.Ctx, path string, s wordStep, res workflow.GroupResult[string]) string {
	at := m.whereIsChild(ctx, path)
	if m.onlyHeard.Intn(2) == 0 || at.attempt > 1 {
		return m.paidByItems(ctx, s)
	}
	var heard []string
	for _, c := range res.Children {
		if c.Out != "" {
			heard = append(heard, c.Out)
		}
	}
	told := m.told(strings.Join(heard, " "))
	for _, c := range m.current(path) {
		if !slices.Contains(told, c) {
			m.doubt(c.path, unheardBelow)
			m.count[unheardBelow]++
		}
	}
	return strings.Join(heard, " ")
}

// paidByItems names what the items of the Spawn just made did in their last attempt, one that failed
// too: the body asks the bank, or its caller would give the call back and not that.
func (m *wordLife) paidByItems(ctx workflow.Ctx, s wordStep) string {
	v, err := m.read(workflow.Info(ctx).Ref.ID)
	if err != nil {
		m.Fatal(err, m.log)
	}
	var ids []string
	for _, l := range v.Children {
		if pathOf(l.Record) != s.id {
			continue
		}
		item, err := m.read(l.Run)
		if err != nil {
			m.Fatal(err, m.log)
		}
		for i, c := range m.charges {
			if c.run == l.Run && c.back == 0 && c.try == item.Attempt {
				ids = append(ids, strconv.Itoa(i))
			}
		}
	}
	return strings.Join(ids, " ")
}

// itemsOf is the list of the Spawn in the attempt that made it: one that a reset kept has the list it had.
func (m *wordLife) itemsOf(ctx workflow.Ctx, s wordStep) []string {
	v, err := m.read(workflow.Info(ctx).Ref.ID)
	if err != nil {
		m.Fatal(err, m.log)
	}
	attempt := v.Attempt
	for _, r := range v.Records {
		if r.Kind == journal.KindSpawn && pathOf(r.Key) == s.id {
			attempt = r.Attempt
		}
	}
	n := s.lists[min(attempt, 2)-1]
	if attempt > 1 && n != s.lists[0] {
		m.count[otherList]++
	}
	switch n {
	case 0:
		m.count[spawnOfNone]++
	case 1:
		m.count[spawnOfOne]++
	}
	return itemsOfSpawn[:n]
}

// whereIsItem is where the child of an item runs. Its path has the item as undo names it.
func (m *wordLife) whereIsItem(ctx workflow.Ctx, path string) place {
	at := m.whereIsChild(ctx, path)
	v, err := m.read(at.run)
	if err != nil {
		m.Fatal(err, m.log)
	}
	at.path = at.at(pathOf(journal.ItemName(v.Parent.Identity)))
	return at
}

// askFor asks the bank for the charge of an item, which says what the seed names, if it does.
func (m *wordLife) askFor(item string, c charge) (string, error) {
	if said := m.items.said[item]; len(said) > 0 {
		m.items.said[item] = said[1:]
		m.next = map[int]int{c.try: said[0]}
		defer func() { m.next = nil }()
	}
	return m.ask(c)
}

// itemsAgain is how an operator starts a Spawn again: as the seed names it the first time, by
// chance then.
func (m *wordLife) itemsAgain(v journal.View, from string) (req journal.ResetRequest) {
	req.From = from
	again := m.items.again
	if v.Attempt > 1 || m.items.said == nil {
		again = m.r.Intn(waysAgain)
	}
	switch again {
	case againKeepDone:
		req.KeepDone = true
	case againNewItem:
		var items []string
		for _, l := range v.Children {
			if l.Record == from {
				items = append(items, from+"/"+journal.ItemName(l.Identity))
			}
		}
		if len(items) > 0 {
			req.NextKey = []string{items[m.r.Intn(len(items))]}
		}
	case againNewGroup:
		req.NextKey = []string{from}
	}
	m.count[[]string{"a Spawn again", "a Spawn again, the done kept", "a Spawn again, a new key for one", "a Spawn again, a new key for all"}[again]]++
	return req
}

func (m *wordLife) isSpawn(v journal.View, call string) bool {
	return slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == call && r.Kind == journal.KindSpawn })
}

// startAgain is a reset through the store, as an operator of an engine makes it: RunInline has
// no option to keep what is done.
func (m *wordLife) startAgain(req journal.ResetRequest) error {
	begun, err := m.takeOrder()
	if err != nil {
		return err
	}
	req.Now, req.Inline = m.host().Now(), true
	if _, err = m.st.Reset(bg, m.id, begun.Lease, req); err == nil {
		return nil
	}
	_, _ = m.st.Settle(bg, begun.Lease, journal.Settlement{Run: m.id, Abandon: true, Now: time.Now()})
	return err
}
