package lives

import (
	"context"
	"math/rand"

	"github.com/ubgo/workflow"
)

// Who gives a charge back with nothing that tells the bank a second try from the first.
const (
	backByPlain = "Do without a key"
	backByFunc  = "Run"
)

// takeKeys makes the refunds of half of the steps of the body, and of all below it, ones without a
// key. The rest of a life with this seed is not drawn anew.
func (m *wordLife) takeKeys(b *wordBody, r *rand.Rand) {
	for ; b != nil; b = b.next {
		for i := range b.steps {
			s := &b.steps[i]
			if x := r.Intn(4); s.back && x < 2 {
				s.backBy = []string{backByPlain, backByFunc}[x]
			}
			if s.kid != nil {
				m.takeKeys(s.kid, r)
			}
		}
	}
}

func (s wordStep) isPlainBack() bool { return s.backBy == backByPlain || s.backBy == backByFunc }

// refundPlain gives back what the call did, without a key.
func (m *wordLife) refundPlain(ctx workflow.Ctx, at place, s wordStep, of func() []*charge) error {
	m.count["a refund by a "+s.backBy]++
	back := func(ctx context.Context) (string, error) { return m.refundWithoutKey(at, s, of) }
	if s.backBy == backByFunc {
		_, err := workflow.Run(ctx, s.id+"-back", back)
		return err
	}
	act := bankAct{name: "refund", provider: provider{false, func(ctx context.Context, _ string) (string, error) { return back(ctx) }}}
	_, err := workflow.Do(ctx, s.id+"-back", act, "")
	return err
}
